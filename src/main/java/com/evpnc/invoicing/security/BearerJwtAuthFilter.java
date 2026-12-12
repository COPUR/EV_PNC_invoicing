package com.evpnc.invoicing.security;
import com.evpnc.invoicing.api.ProblemDetailsResponse;
import com.nimbusds.jose.JOSEException;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.crypto.RSASSAVerifier;
import com.nimbusds.jose.jwk.JWK;
import com.nimbusds.jose.jwk.JWKSet;
import com.nimbusds.jose.jwk.RSAKey;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.text.ParseException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.Date;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;
import tools.jackson.databind.ObjectMapper;
/** Enforces RS256 Bearer JWT authentication, scopes, and tenant alignment on {@code /v1/**} (DPoP rejected). */
@Component @Order(Ordered.HIGHEST_PRECEDENCE + 20)
public class BearerJwtAuthFilter extends OncePerRequestFilter {
    private record CachedJwks(JWKSet set, Instant fetched, Instant exp) { }
    private record Rej(HttpStatus status, String code, String detail) { }
    private static final String PROBLEM_BASE = "https://problems.evpnc.example/invoicing/";
    private static final Set<String> GUEST_RECEIPT_ROLES = Set.of(
        "DRIVER", "GUEST", "OPERATOR", "EMSP", "CPO", "ADMIN", "SERVICE");
    private final ObjectMapper mapper; private final Clock clock; private final boolean enabled;
    private final String jwksUri; private final String issuerUri; private final String audience;
    private final long skewSec;
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
    private volatile CachedJwks cachedJwks;
    @Autowired public BearerJwtAuthFilter(ObjectProvider<ObjectMapper> omP, ObjectProvider<Clock> clockP,
            @Value("${con.auth.enabled:true}") boolean en, @Value("${con.auth.jwks-uri:}") String jwks,
            @Value("${con.auth.issuer-uri:}") String iss,
            @Value("${con.auth.audience:evpnc-consent-decision}") String aud,
            @Value("${con.auth.clock-skew-seconds:60}") long skew) {
        this(omP.getIfAvailable(ObjectMapper::new), clockP.getIfAvailable(Clock::systemUTC), en, jwks, iss, aud, skew);
    } BearerJwtAuthFilter(ObjectMapper om, Clock clock, boolean en, String jwks, String iss, String aud, long skew) {
        this.mapper = Objects.requireNonNull(om); this.clock = Objects.requireNonNull(clock); this.enabled = en;
        this.jwksUri = jwks == null ? "" : jwks.trim(); this.issuerUri = iss == null ? "" : iss.trim();
        this.audience = aud == null ? "" : aud.trim(); this.skewSec = Math.max(0L, skew); }
    @Override protected boolean shouldNotFilter(HttpServletRequest r) {
        String u = r.getRequestURI(); return u == null || (!u.startsWith("/v1/") && !u.startsWith("/api/v1/")); }
    @Override protected void doFilterInternal(HttpServletRequest req, HttpServletResponse res, FilterChain chain)
            throws ServletException, IOException { if (!enabled) { chain.doFilter(req, res); return; }
        Rej rej = authorize(req); if (rej != null) { reject(req, res, rej); return; } chain.doFilter(req, res); }
    private Rej authorize(HttpServletRequest req) { String auth = req.getHeader(HttpHeaders.AUTHORIZATION);
        String tok = (auth != null && auth.startsWith("Bearer ")) ? auth.substring(7).trim() : "";
        if (tok.isEmpty()) { return new Rej(HttpStatus.UNAUTHORIZED, "missing_bearer_token", "Bearer required"); }
        JWTClaimsSet c = parseAndVerify(tok);
        if (c == null) { return new Rej(HttpStatus.UNAUTHORIZED, "invalid_token", "Invalid JWT"); }
        Instant now = clock.instant(); Date exp = c.getExpirationTime(); Date nbf = c.getNotBeforeTime();
        if (exp == null || exp.toInstant().plusSeconds(skewSec).isBefore(now)) {
            return new Rej(HttpStatus.UNAUTHORIZED, "token_expired", "Bearer JWT expired"); }
        if (nbf != null && nbf.toInstant().minusSeconds(skewSec).isAfter(now)) {
            return new Rej(HttpStatus.UNAUTHORIZED, "token_not_yet_valid", "Bearer JWT not active"); }
        if (issuerUri.isBlank() || !issuerUri.equals(c.getIssuer())) {
            return new Rej(HttpStatus.UNAUTHORIZED, "invalid_issuer", "Issuer mismatch"); }
        if (audience.isBlank() || c.getAudience() == null || !c.getAudience().contains(audience)) {
            return new Rej(HttpStatus.UNAUTHORIZED, "invalid_audience", "Audience mismatch"); }
        boolean guestReceipt = isGuestReceiptPath(req.getRequestURI());
        Set<String> tokenScopes = scopes(c);
        if (guestReceipt) {
            boolean readOp = "GET".equalsIgnoreCase(req.getMethod());
            if (readOp) {
                if (!tokenScopes.contains("invoices:read") && !tokenScopes.contains("guest:receipts:read")) {
                    return new Rej(HttpStatus.FORBIDDEN, "insufficient_scope",
                        "Missing scope: guest:receipts:read or invoices:read"); }
            } else if (!tokenScopes.contains("invoices:write")) {
                return new Rej(HttpStatus.FORBIDDEN, "insufficient_scope", "Missing scope: invoices:write"); }
            if (roles(c).stream().noneMatch(GUEST_RECEIPT_ROLES::contains)) {
                return new Rej(HttpStatus.FORBIDDEN, "insufficient_role",
                    "Missing or disallowed RBAC role for guest receipt"); }
        } else {
            String sc = "GET".equalsIgnoreCase(req.getMethod()) ? "invoices:read" : "invoices:write";
            if (!tokenScopes.contains(sc)) {
                return new Rej(HttpStatus.FORBIDDEN, "insufficient_scope", "Missing scope: " + sc); }
        }
        String ht = req.getHeader("X-Tenant-Id"); Object ct = c.getClaim("tenant_id");
        String ctv = ct == null ? "" : String.valueOf(ct).trim();
        if (ctv.isBlank() || (ht != null && !ht.isBlank() && !ctv.equalsIgnoreCase(ht.trim()))) {
            return new Rej(HttpStatus.FORBIDDEN, "tenant_mismatch", "Token tenant_id mismatch"); } return null; }
    private static boolean isGuestReceiptPath(String uri) {
        return uri != null && (uri.equals("/v1/guest/receipts") || uri.startsWith("/v1/guest/receipts/")
            || uri.equals("/api/v1/guest/receipts") || uri.startsWith("/api/v1/guest/receipts/")); }
    private static Set<String> scopes(JWTClaimsSet c) {
        Set<String> out = new LinkedHashSet<>();
        addTokens(out, c.getClaim("scope"), false);
        addTokens(out, c.getClaim("scp"), false);
        return Set.copyOf(out); }
    private static Set<String> roles(JWTClaimsSet c) {
        Set<String> out = new LinkedHashSet<>();
        addTokens(out, c.getClaim("role"), true);
        addTokens(out, c.getClaim("roles"), true);
        addTokens(out, c.getClaim("authorities"), true);
        return Set.copyOf(out); }
    private static void addTokens(Set<String> out, Object raw, boolean upperCase) {
        if (raw == null) { return; }
        if (raw instanceof Collection<?> col) {
            for (Object i : col) { addTokens(out, i, upperCase); }
            return;
        }
        for (String token : String.valueOf(raw).split("[\\s,]+")) {
            String trimmed = token.trim();
            if (!trimmed.isEmpty()) {
                out.add(upperCase ? trimmed.toUpperCase(Locale.ROOT) : trimmed);
            }
        }
    }
    private JWTClaimsSet parseAndVerify(String token) { try { SignedJWT jwt = SignedJWT.parse(token);
            if (!JWSAlgorithm.RS256.equals(jwt.getHeader().getAlgorithm())) { return null; }
            String kid = jwt.getHeader().getKeyID(); JWKSet jwks = fetchJwks(kid, false);
            if (jwks == null) { return null; } if (!verify(jwt, jwks, kid)) {
                if (kid == null || hasKid(jwks, kid)) { return null; } jwks = fetchJwks(kid, true);
                if (jwks == null || !verify(jwt, jwks, kid)) { return null; } } return jwt.getJWTClaimsSet();
        } catch (ParseException | JOSEException ex) { return null; } }
    private static boolean hasKid(JWKSet set, String kid) {
        return kid != null && set.getKeys().stream().anyMatch(k -> kid.equals(k.getKeyID())); }
    private static boolean verify(SignedJWT jwt, JWKSet set, String kid) throws JOSEException {
        for (JWK k : set.getKeys()) { if (k instanceof RSAKey rsa && (kid == null || kid.equals(rsa.getKeyID()))
                    && jwt.verify(new RSASSAVerifier(rsa))) { return true; } } return false; }
    private JWKSet fetchJwks(String kid, boolean force) { if (jwksUri.isBlank()) { return null; }
        Instant now = clock.instant(); CachedJwks cur = this.cachedJwks;
        if (cur != null && cur.exp().isAfter(now) && (!force || hasKid(cur.set(), kid)
                || cur.fetched().plusSeconds(10L).isAfter(now))) { return cur.set(); } try {
            HttpResponse<String> r = http.send(HttpRequest.newBuilder(URI.create(jwksUri))
                .timeout(Duration.ofSeconds(3)).GET().build(), HttpResponse.BodyHandlers.ofString());
            if (r.statusCode() != 200) { return null; } JWKSet loaded = JWKSet.parse(r.body());
            this.cachedJwks = new CachedJwks(loaded, now, now.plusSeconds(300L)); return loaded;
        } catch (InterruptedException ex) { Thread.currentThread().interrupt(); return null; }
        catch (IOException | ParseException | IllegalArgumentException ex) { return null; } }
    private void reject(HttpServletRequest req, HttpServletResponse res, Rej rej) throws IOException {
        if (rej.status() == HttpStatus.UNAUTHORIZED) {
            res.setHeader(HttpHeaders.WWW_AUTHENTICATE, "Bearer realm=\"evpnc-consent\", error=\"invalid_token\""); }
        String reqId = req.getHeader("X-Request-ID");
        res.setStatus(rej.status().value()); res.setContentType(MediaType.APPLICATION_PROBLEM_JSON_VALUE);
        res.getWriter().write(mapper.writeValueAsString(new ProblemDetailsResponse(
            URI.create(PROBLEM_BASE + rej.code()), rej.status().getReasonPhrase(), rej.status().value(),
            rej.code(), rej.detail(), req.getRequestURI(), (reqId == null || reqId.isBlank()) ? null : reqId))); } }
