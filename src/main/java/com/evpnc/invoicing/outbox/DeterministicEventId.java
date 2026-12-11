package com.evpnc.invoicing.outbox;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
/** Deterministic RFC 9562 UUIDv8 event IDs, partition keys, traceparent, and error sanitization helpers. */
public final class DeterministicEventId { private static final Pattern Q_PAT = Pattern.compile("\\?[^\\s]*");
    private static final Pattern U_PAT = Pattern.compile("(https?://)[^\\s/@]+@");
    private static final Pattern T_PAT = Pattern.compile("^00-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$");
    private static final HexFormat HEX = HexFormat.of(); private static final SecureRandom RNG = new SecureRandom();
    private DeterministicEventId() { }
    public static UUID forInvoiceStateChanged(String tenantId, String paymentId, String invoiceId, String state) {
        return fromCanonical("ev.invoice.invoice-state-changed.v1|" + req(tenantId).toLowerCase(Locale.ROOT)
            + "|" + req(paymentId) + "|" + req(invoiceId) + "|" + req(state).toUpperCase(Locale.ROOT)); }
    public static UUID fromCanonical(String input) { try {
            byte[] h = MessageDigest.getInstance("SHA-256").digest(req(input).getBytes(StandardCharsets.UTF_8));
            h[6] = (byte) ((h[6] & 0x0F) | 0x80); h[8] = (byte) ((h[8] & 0x3F) | 0x80);
            return new UUID(ByteBuffer.wrap(h, 0, 8).getLong(), ByteBuffer.wrap(h, 8, 8).getLong());
        } catch (NoSuchAlgorithmException ex) { throw new IllegalStateException("SHA-256 unavailable", ex); } }
    public static String partitionKey(String t, String p) { return req(t).toLowerCase(Locale.ROOT) + ":" + req(p); }
    public static String sanitizeError(String d) { if (d == null || d.isBlank()) { return "Outbox publish failed"; }
        String flat = d.replace('\r', ' ').replace('\n', ' ').replace('\t', ' ').trim();
        String s = U_PAT.matcher(Q_PAT.matcher(flat).replaceAll("")).replaceAll("$1");
        return s.length() <= 512 ? s : s.substring(0, 512); }
    public static long backoffMs(int attempts, long retryMs, long maxRetryMs) { long b = Math.max(500L, retryMs);
        long c = maxRetryMs > 0L ? Math.min(5000L, Math.max(b, maxRetryMs)) : 5000L;
        return Math.min(c, Math.max(500L, b << Math.min(Math.max(attempts - 1, 0), 4))); }
    public static String resolveTraceparent(String cand) { if (cand != null && !cand.isBlank()) {
            String n = cand.trim().toLowerCase(Locale.ROOT); Matcher m = T_PAT.matcher(n);
            if (m.matches() && !"00000000000000000000000000000000".equals(m.group(1))
                    && !"0000000000000000".equals(m.group(2))) { return n; } }
        byte[] t = new byte[16]; byte[] s = new byte[8]; RNG.nextBytes(t); t[0] |= 1; RNG.nextBytes(s); s[0] |= 1;
        return "00-" + HEX.formatHex(t) + "-" + HEX.formatHex(s) + "-01"; }
    public static void applyCloudEventHeaders(Map<String, String> tgt, UUID eid, String tp, Instant at,
            String aid, String tr, String corr, String t, boolean ov) {
        String c = (corr != null && !corr.isBlank()) ? corr : eid.toString();
        Map<String, String> b = Map.of("ce_specversion", "1.0", "ce_type", tp, "ce_source",
            "urn:evpnc:service:invoicing", "ce_time", at.toString(), "ce_subject", aid, "correlationid", c);
        if (ov) { tgt.putAll(b); } else { b.forEach(tgt::putIfAbsent); }
        tgt.put("ce_id", eid.toString()); tgt.put("traceparent", tr);
        tgt.put("dataclass", "pseudonymous"); tgt.put("tenant_id", t.toLowerCase(Locale.ROOT)); }
    private static String req(String v) {
        if (v == null || v.isBlank()) { throw new IllegalArgumentException("blank"); } return v.trim(); } }
