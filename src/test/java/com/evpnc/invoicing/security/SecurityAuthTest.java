package com.evpnc.invoicing.security;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.MACSigner;
import com.nimbusds.jose.crypto.RSASSASigner;
import com.nimbusds.jose.jwk.JWKSet;
import com.nimbusds.jose.jwk.RSAKey;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.PlainJWT;
import com.nimbusds.jwt.SignedJWT;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.interfaces.RSAPrivateKey;
import java.security.interfaces.RSAPublicKey;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.util.Date;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import tools.jackson.databind.ObjectMapper;
class SecurityAuthTest { private static final String ISS = "https://auth.evpnc.local";
    private static final String AUD = "evpnc-consent-decision"; private HttpServer srv;
    @AfterEach void tearDown() { if (srv != null) { srv.stop(0); } }
    @Test void enforcesBearerJwtRejectsDpopAndHandlesJwksRotation() throws Exception {
        RSAKey k1 = rsa("k1"); RSAKey k2 = rsa("k2");
        AtomicReference<String> jwks = new AtomicReference<>(new JWKSet(k1.toPublicJWK()).toString());
        AtomicInteger hits = new AtomicInteger(); AtomicInteger code = new AtomicInteger(200);
        srv = HttpServer.create(new InetSocketAddress(0), 0); srv.createContext("/jwks", ex -> {
            hits.incrementAndGet(); byte[] b = jwks.get().getBytes(StandardCharsets.UTF_8);
            ex.sendResponseHeaders(code.get(), b.length); try (var os = ex.getResponseBody()) { os.write(b); } });
        srv.start(); MutableClock clk = new MutableClock(Instant.parse("2026-12-07T00:00:00Z"));
        String uri = "http://127.0.0.1:" + srv.getAddress().getPort() + "/jwks";
        BearerJwtAuthFilter f = new BearerJwtAuthFilter(new ObjectMapper(), clk, true, uri, ISS, AUD, 30L);
        assertTrue(f.shouldNotFilter(req("GET", "/actuator/health", null, null)));
        assertFalse(f.shouldNotFilter(req("GET", "/v1/invoices", null, null)));
        assertFalse(f.shouldNotFilter(req("GET", "/api/v1/invoices", null, null)));
        var bf = new StaticListableBeanFactory();
        var off = new BearerJwtAuthFilter(bf.getBeanProvider(ObjectMapper.class),
            bf.getBeanProvider(Clock.class), false, "", "", "", 0L); MockFilterChain chOff = new MockFilterChain();
        off.doFilter(req("GET", "/v1/invoices", null, null), new MockHttpServletResponse(), chOff);
        assertTrue(chOff.getRequest() != null); rej(f, "GET", null, null, 401, "missing_bearer_token");
        rej(f, "GET", "DPoP tok", null, 401, "missing_bearer_token");
        rej(f, "GET", "Bearer " + new PlainJWT(cl(clk, 300, 0, ISS, AUD, "invoices:read", "t1")).serialize(),
            null, 401, "invalid_token"); SignedJWT hs = new SignedJWT(new JWSHeader(JWSAlgorithm.HS256),
            cl(clk, 300, 0, ISS, AUD, "invoices:read", "t1"));
        hs.sign(new MACSigner("01234567890123456789012345678901".getBytes(StandardCharsets.UTF_8)));
        rej(f, "GET", "Bearer " + hs.serialize(), null, 401, "invalid_token");
        rej(f, "GET", b(k2, clk, 300, 0, ISS, AUD, "invoices:read", "t1"), null, 401, "invalid_token");
        rej(f, "GET", b(k1, clk, -60, 0, ISS, AUD, "invoices:read", "t1"), null, 401, "token_expired");
        rej(f, "GET", b(k1, clk, 300, 90, ISS, AUD, "invoices:read", "t1"), null, 401, "token_not_yet_valid");
        rej(f, "GET", b(k1, clk, 300, 0, "https://other", AUD, "invoices:read", "t1"), null, 401, "invalid_issuer");
        rej(f, "GET", b(k1, clk, 300, 0, ISS, "other-aud", "invoices:read", "t1"), null, 401, "invalid_audience");
        rej(f, "GET", b(k1, clk, 300, 0, ISS, AUD, "invoices:write", "t1"), null, 403, "insufficient_scope");
        rej(f, "POST", b(k1, clk, 300, 0, ISS, AUD, "invoices:read", "t1"), "t1", 403, "insufficient_scope");
        rej(f, "GET", b(k1, clk, 300, 0, ISS, AUD, List.of("invoices:read"), "t1"), "t2", 403, "tenant_mismatch");
        rej(f, "GET", b(k1, clk, 300, 0, ISS, AUD, "invoices:read", ""), "t1", 403, "tenant_mismatch");
        String valid = b(k1, clk, 300, 0, ISS, AUD, "invoices:read invoices:write", "t1");
        MockFilterChain ok1 = new MockFilterChain();
        f.doFilter(req("GET", "/v1/invoices", valid, "t1"), new MockHttpServletResponse(), ok1);
        assertTrue(ok1.getRequest() != null); int h1 = hits.get();
        f.doFilter(req("POST", "/v1/invoices", valid, "t1"), new MockHttpServletResponse(), new MockFilterChain());
        assertEquals(h1, hits.get());
        jwks.set(new JWKSet(List.of(k1.toPublicJWK(), k2.toPublicJWK())).toString()); clk.plus(12L);
        MockFilterChain ok2 = new MockFilterChain();
        f.doFilter(req("GET", "/v1/invoices", b(k2, clk, 300, 0, ISS, AUD, "invoices:read", "t1"), "t1"),
            new MockHttpServletResponse(), ok2); assertTrue(ok2.getRequest() != null && hits.get() > h1);
        code.set(500); clk.plus(400L); rej(f, "GET", valid, "t1", 401, "invalid_token"); }
    @Test void enforcesAuthScopeRoleRbacAndTenantOnGuestReceiptsEndpoint() throws Exception {
        RSAKey key = rsa("k-guest");
        String jwksBody = new JWKSet(key.toPublicJWK()).toString();
        srv = HttpServer.create(new InetSocketAddress(0), 0);
        srv.createContext("/jwks", ex -> {
            byte[] b = jwksBody.getBytes(StandardCharsets.UTF_8);
            ex.sendResponseHeaders(200, b.length);
            try (var os = ex.getResponseBody()) { os.write(b); }
        });
        srv.start();
        MutableClock clk = new MutableClock(Instant.parse("2026-12-07T00:00:00Z"));
        String uri = "http://127.0.0.1:" + srv.getAddress().getPort() + "/jwks";
        BearerJwtAuthFilter filter = new BearerJwtAuthFilter(new ObjectMapper(), clk, true, uri, ISS, AUD, 30L);
        String guestPath = "/v1/guest/receipts/pay-guest-1";
        assertFalse(filter.shouldNotFilter(req("GET", guestPath, null, null)));
        assertFalse(filter.shouldNotFilter(req("GET", "/api" + guestPath, null, null)));
        rejPath(filter, "GET", guestPath, null, "t1", 401, "missing_bearer_token");
        rejPath(filter, "GET", guestPath,
            bRole(key, clk, ISS, AUD, "invoices:write", "t1", "DRIVER"), "t1", 403, "insufficient_scope");
        rejPath(filter, "GET", guestPath,
            bRole(key, clk, ISS, AUD, "guest:receipts:read", "t1", null), "t1", 403, "insufficient_role");
        rejPath(filter, "GET", guestPath,
            bRole(key, clk, ISS, AUD, "guest:receipts:read", "t1", "VIEWER"), "t1", 403, "insufficient_role");
        rejPath(filter, "GET", guestPath,
            bRole(key, clk, ISS, AUD, "guest:receipts:read", "t1", "DRIVER"), "t2", 403, "tenant_mismatch");
        for (String role : List.of("DRIVER", "OPERATOR", "SERVICE")) {
            MockFilterChain pass = new MockFilterChain();
            filter.doFilter(req("GET", guestPath,
                bRole(key, clk, ISS, AUD, "guest:receipts:read", "t1", role), "t1"),
                new MockHttpServletResponse(), pass);
            assertTrue(pass.getRequest() != null, "Expected RBAC pass for role=" + role);
        }
    }
    private static void rej(BearerJwtAuthFilter f, String m, String auth, String t, int st, String c)
            throws Exception {
        rejPath(f, m, "/v1/invoices", auth, t, st, c);
    }
    private static void rejPath(BearerJwtAuthFilter f, String m, String path, String auth, String t, int st, String c)
            throws Exception {
        MockHttpServletResponse res = new MockHttpServletResponse(); MockFilterChain ch = new MockFilterChain();
        f.doFilter(req(m, path, auth, t), res, ch);
        assertEquals(st, res.getStatus()); assertTrue(ch.getRequest() == null);
        assertEquals("application/problem+json", res.getContentType());
        assertTrue(res.getContentAsString().contains(c));
        if (st == 401) { assertTrue(String.valueOf(res.getHeader("WWW-Authenticate")).startsWith("Bearer ")); } }
    private static MockHttpServletRequest req(String m, String u, String a, String t) {
        MockHttpServletRequest r = new MockHttpServletRequest(m, u); r.addHeader("X-Request-ID", "req-1");
        if (a != null) { r.addHeader("Authorization", a); } if (t != null) { r.addHeader("X-Tenant-Id", t); }
        return r; } private static RSAKey rsa(String kid) throws Exception {
        KeyPairGenerator g = KeyPairGenerator.getInstance("RSA"); g.initialize(2048); KeyPair kp = g.generateKeyPair();
        return new RSAKey.Builder((RSAPublicKey) kp.getPublic()).privateKey((RSAPrivateKey) kp.getPrivate())
            .keyID(kid).build(); }
    private static JWTClaimsSet cl(Clock c, long eo, long no, String i, String a, Object s, String t) {
        Instant now = c.instant();
        return new JWTClaimsSet.Builder().issuer(i).audience(a).expirationTime(Date.from(now.plusSeconds(eo)))
            .notBeforeTime(Date.from(now.plusSeconds(no))).claim("scope", s).claim("tenant_id", t).build(); }
    private static String b(RSAKey k, Clock c, long eo, long no, String i, String a, Object s, String t)
            throws Exception {
        SignedJWT j = new SignedJWT(new JWSHeader.Builder(JWSAlgorithm.RS256).keyID(k.getKeyID()).build(),
            cl(c, eo, no, i, a, s, t)); j.sign(new RSASSASigner(k)); return "Bearer " + j.serialize(); }
    private static String bRole(RSAKey k, Clock c, String iss, String aud, Object sc, String t, String role)
            throws Exception {
        Instant now = c.instant();
        JWTClaimsSet.Builder cb = new JWTClaimsSet.Builder().issuer(iss).audience(aud)
            .expirationTime(Date.from(now.plusSeconds(300L)))
            .notBeforeTime(Date.from(now))
            .claim("scope", sc).claim("tenant_id", t);
        if (role != null) { cb.claim("role", role); }
        SignedJWT j = new SignedJWT(new JWSHeader.Builder(JWSAlgorithm.RS256).keyID(k.getKeyID()).build(), cb.build());
        j.sign(new RSASSASigner(k));
        return "Bearer " + j.serialize();
    }
    static final class MutableClock extends Clock {
        private Instant cur; MutableClock(Instant i) { this.cur = i; } void plus(long s) { cur = cur.plusSeconds(s); }
        @Override public ZoneId getZone() { return ZoneId.of("UTC"); }
        @Override public Clock withZone(ZoneId z) { return this; }
        @Override public Instant instant() { return cur; }
    } }
