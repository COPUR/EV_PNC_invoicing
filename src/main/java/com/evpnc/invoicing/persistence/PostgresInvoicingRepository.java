package com.evpnc.invoicing.persistence;
import com.evpnc.invoicing.GibInvoiceIssuerPort;
import com.evpnc.invoicing.InvoiceConflictException;
import com.evpnc.invoicing.InvoiceSagaService;
import com.evpnc.invoicing.outbox.DeterministicEventId;
import com.evpnc.invoicing.outbox.OutboxEvent;
import com.evpnc.invoicing.outbox.OutboxRepository;
import com.evpnc.invoicing.outbox.OutboxSchemaMigrationRunner;
import com.evpnc.invoicing.outbox.OutboxStatus;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import javax.sql.DataSource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.ObjectMapper;
/** Spring-transaction-aware PostgreSQL {@link InvoicingRepository} and {@link OutboxRepository}. */
public class PostgresInvoicingRepository implements InvoicingRepository, OutboxRepository {
    private record CdrRow(String p, String c, String d, Long k, String cr, String tr) { }
    private record CapRow(long m, String cu, String d, String cr, String tr) { }
    private static final String LOCK = "SELECT pg_advisory_xact_lock(hashtext(?))";
    private static final String CDR_S = "SELECT payment_id,cdr_id,driver_ref,kwh_millis,correlation_id,traceparent"
        + " FROM public.invoice_cdr_events WHERE tenant_id=? AND ";
    private static final String CDR_I = "INSERT INTO public.invoice_cdr_events(tenant_id,payment_id,cdr_id,driver_ref,"
        + "kwh_millis,correlation_id,traceparent,received_at) VALUES(?,?,?,?,?,?,?,?) ON CONFLICT DO NOTHING";
    private static final String CAP_S = "SELECT total_minor,currency,driver_ref,correlation_id,traceparent FROM "
        + "public.invoice_payment_captured_events WHERE tenant_id=? AND payment_id=? FOR UPDATE";
    private static final String CAP_I = "INSERT INTO public.invoice_payment_captured_events(tenant_id,payment_id,"
        + "total_minor,currency,driver_ref,captured_at,correlation_id,traceparent,received_at) VALUES(?,?,?,?,?,?,?,?,"
        + "?) ON CONFLICT DO NOTHING";
    private static final String INV_S = "SELECT invoice_id,payment_id,cdr_id,total_minor,currency,issued_at,"
        + "driver_ref,kwh_millis FROM public.invoice_records WHERE tenant_id=?";
    private static final String INV_I = "INSERT INTO public.invoice_records(tenant_id,invoice_id,payment_id,cdr_id,"
        + "driver_ref,total_minor,currency,kwh_millis,state,issued_at) VALUES(?,?,?,?,?,?,?,?,'ISSUED',?) ON CONFLICT"
        + " DO NOTHING";
    private static final String OB_C = "outbox_id,sequence_no,producer_service,tenant_id,aggregate_type,aggregate_id,"
        + "aggregate_version,driver_ref,event_id,event_type,topic,partition_key,payload_json::text AS payload_json,"
        + "headers_json::text AS headers_json,correlation_id,traceparent,status,worker_id,claim_token,claimed_at,"
        + "lease_expires_at,attempts,max_attempts,next_attempt_at,published_at,kafka_partition,kafka_offset,"
        + "last_error,created_at,updated_at";
    private static final String OB_I = "INSERT INTO public.invoice_outbox_events(outbox_id,producer_service,tenant_id,"
        + "aggregate_type,aggregate_id,aggregate_version,driver_ref,event_id,event_type,topic,partition_key,"
        + "payload_json,headers_json,correlation_id,traceparent,status,attempts,max_attempts,next_attempt_at,"
        + "created_at,updated_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,CAST(? AS jsonb),CAST(? AS jsonb),?,?,?,?,?,?,?,?) "
        + "ON CONFLICT(event_id) DO NOTHING";
    private static final String OB_CL = "WITH c AS(SELECT e.outbox_id FROM public.invoice_outbox_events e WHERE "
        + "((e.status IN('PENDING','FAILED') AND e.next_attempt_at<=?) OR (e.status='IN_FLIGHT' AND "
        + "e.lease_expires_at<=?)) AND e.producer_service=ANY(?) AND NOT EXISTS(SELECT 1 FROM "
        + "public.invoice_outbox_events p WHERE p.topic=e.topic AND p.partition_key=e.partition_key AND p.status "
        + "IN('PENDING','IN_FLIGHT','FAILED') AND p.sequence_no<e.sequence_no) ORDER BY e.sequence_no ASC LIMIT ? FOR "
        + "UPDATE OF e SKIP LOCKED) UPDATE public.invoice_outbox_events t SET status='IN_FLIGHT',worker_id=?,"
        + "claim_token=?,claimed_at=?,lease_expires_at=?,attempts=t.attempts+1,updated_at=? FROM c WHERE "
        + "t.outbox_id=c.outbox_id RETURNING t." + OB_C;
    private static final String OB_PU = "UPDATE public.invoice_outbox_events SET status='PUBLISHED',published_at=?,"
        + "kafka_partition=?,kafka_offset=?,claim_token=NULL,lease_expires_at=NULL,worker_id=NULL,last_error=NULL,"
        + "updated_at=? WHERE outbox_id=? AND claim_token=? AND status='IN_FLIGHT'";
    private static final String OB_FA = "UPDATE public.invoice_outbox_events SET status=CASE WHEN max_attempts>0 AND "
        + "attempts>=max_attempts THEN 'DEAD_LETTER' ELSE 'FAILED' END,next_attempt_at=CASE WHEN max_attempts>0 AND "
        + "attempts>=max_attempts THEN CAST(? AS timestamptz) ELSE CAST(? AS timestamptz) END,claim_token=NULL,"
        + "lease_expires_at=NULL,worker_id=NULL,last_error=?,updated_at=? WHERE outbox_id=? AND claim_token=? "
        + "AND status='IN_FLIGHT'";
    private static final String OB_RL = "UPDATE public.invoice_outbox_events SET status='PENDING',attempts=GREATEST(0,"
        + "attempts-1),next_attempt_at=?,worker_id=NULL,claim_token=NULL,claimed_at=NULL,lease_expires_at=NULL,"
        + "updated_at=? WHERE outbox_id=? AND claim_token=? AND status='IN_FLIGHT'";
    private static final String OB_RC = "UPDATE public.invoice_outbox_events SET status='PENDING',worker_id=NULL,"
        + "claim_token=NULL,lease_expires_at=NULL,next_attempt_at=?,updated_at=? WHERE producer_service=ANY(?) AND "
        + "status='IN_FLIGHT' AND(worker_id=? OR lease_expires_at<=?)";
    private final DataSource ds; private final TransactionTemplate tx; private final Clock clock;
    public PostgresInvoicingRepository(DataSource ds, PlatformTransactionManager txM, Clock c) {
        this.ds = Objects.requireNonNull(ds); this.tx = new TransactionTemplate(Objects.requireNonNull(txM));
        this.clock = Objects.requireNonNull(c); }
    @Override public Optional<InvoiceSagaService.IssuedInvoice> recordCdrAndTryIssue(CdrEventCommand c,
            GibInvoiceIssuerPort is, OutboxRepository ob, ObjectMapper m, String tp, int ma) {
        return tx.execute(s -> {
            q1(LOCK, "Lock failed", new Object[]{c.tenantId() + "|" + c.paymentId()}, r -> 1);
            String cs = CDR_S + "(payment_id=? OR cdr_id=?) FOR UPDATE";
            CdrRow ex = findCdr(cs, c.tenantId(), c.paymentId(), c.cdrId());
            if (ex != null) { valCdr(ex, c.paymentId(), c.cdrId()); }
            else if (exec(CDR_I, c.tenantId(), c.paymentId(), c.cdrId(), c.driverRef(), c.kwhMillis(),
                    c.correlationId(), c.traceparent(), Timestamp.from(clock.instant())) == 0) {
                CdrRow r = findCdr(cs, c.tenantId(), c.paymentId(), c.cdrId());
                if (r != null) { valCdr(r, c.paymentId(), c.cdrId()); } }
            return tryIssue(c.tenantId(), c.paymentId(), is, ob, m, tp, ma); }); }
    @Override public Optional<InvoiceSagaService.IssuedInvoice> recordCaptureAndTryIssue(PaymentCapturedCommand c,
            GibInvoiceIssuerPort is, OutboxRepository ob, ObjectMapper m, String tp, int ma) {
        return tx.execute(s -> {
            q1(LOCK, "Lock failed", new Object[]{c.tenantId() + "|" + c.paymentId()}, r -> 1);
            CapRow ex = findCap(c.tenantId(), c.paymentId());
            if (ex != null && (ex.m() != c.totalMinor() || !ex.cu().equals(c.currency()))) {
                throw new InvoiceConflictException("Conflicting capture for paymentId: " + c.paymentId());
            } else if (ex == null) {
                exec(CAP_I, c.tenantId(), c.paymentId(), c.totalMinor(), c.currency(), c.driverRef(),
                    c.capturedAt() != null ? Timestamp.from(c.capturedAt()) : null, c.correlationId(),
                    c.traceparent(), Timestamp.from(clock.instant())); }
            return tryIssue(c.tenantId(), c.paymentId(), is, ob, m, tp, ma); }); }
    @Override public Optional<InvoiceSagaService.IssuedInvoice> findByPaymentId(String t, String p) {
        var r = queryInv(INV_S + " AND payment_id=?", List.of(t, p));
        return r.isEmpty() ? Optional.empty() : Optional.of(r.getFirst()); }
    @Override public List<InvoiceSagaService.IssuedInvoice> findInvoices(String t, String d, String c, String p) {
        StringBuilder s = new StringBuilder(INV_S); List<Object> ps = new ArrayList<>(); ps.add(t);
        addF(s, ps, "driver_ref", d); addF(s, ps, "cdr_id", c); addF(s, ps, "payment_id", p);
        return queryInv(s.append(" ORDER BY issued_at DESC, invoice_id ASC").toString(), ps); }
    @Override public boolean insertIdempotent(OutboxEvent e) {
        Objects.requireNonNull(e);
        return exec(OB_I, e.outboxId(), e.producerService(), e.tenantId(), e.aggregateType(), e.aggregateId(),
            e.aggregateVersion(), e.driverRef(), e.eventId(), e.eventType(), e.topic(), e.partitionKey(),
            e.payloadJson(), e.headersJson(), e.correlationId(), e.traceparent(), e.status().name(), e.attempts(),
            e.maxAttempts(), Timestamp.from(e.nextAttemptAt()), Timestamp.from(e.createdAt()),
            Timestamp.from(e.updatedAt())) > 0; }
    @Override public List<OutboxEvent> claimBatch(String tenantId, Set<String> excludedTenants,
            List<String> ps, int bs, Duration lease, String wid, String tok) {
        if (bs <= 0 || ps == null || ps.isEmpty()) { return List.of(); }
        Instant now = clock.instant(); Timestamp ts = Timestamp.from(now);
        List<Object> params = new ArrayList<>();
        params.add(ts); params.add(ts); params.add(ps.toArray(String[]::new));
        StringBuilder tf = new StringBuilder();
        if (tenantId != null && !tenantId.isBlank()) {
            tf.append(" AND e.tenant_id=?"); params.add(tenantId.trim().toLowerCase(Locale.ROOT)); }
        if (excludedTenants != null && !excludedTenants.isEmpty()) {
            tf.append(" AND NOT (e.tenant_id=ANY(?))");
            params.add(excludedTenants.stream().map(s -> s.trim().toLowerCase(Locale.ROOT))
                    .toArray(String[]::new)); }
        params.add(bs); params.add(Objects.requireNonNull(wid)); params.add(toUuid(tok));
        params.add(ts); params.add(Timestamp.from(now.plus(Objects.requireNonNull(lease)))); params.add(ts);
        String sql = "WITH c AS(SELECT e.outbox_id FROM public.invoice_outbox_events e WHERE "
                + "((e.status IN('PENDING','FAILED') AND e.next_attempt_at<=?) OR (e.status='IN_FLIGHT' AND "
                + "e.lease_expires_at<=?)) AND e.producer_service=ANY(?)" + tf + " AND NOT EXISTS(SELECT 1 FROM "
                + "public.invoice_outbox_events p WHERE p.topic=e.topic AND p.partition_key=e.partition_key AND "
                + "p.status IN('PENDING','IN_FLIGHT','FAILED') AND p.sequence_no<e.sequence_no) ORDER BY "
                + "e.sequence_no ASC LIMIT ? FOR UPDATE OF e SKIP LOCKED) UPDATE public.invoice_outbox_events t "
                + "SET status='IN_FLIGHT',worker_id=?,claim_token=?,claimed_at=?,lease_expires_at=?,"
                + "attempts=t.attempts+1,updated_at=? FROM c WHERE t.outbox_id=c.outbox_id RETURNING t." + OB_C;
        var rows = new ArrayList<>(OutboxSchemaMigrationRunner.withStmt(ds, sql, "Claim failed",
            params, PostgresInvoicingRepository::readEv));
        rows.sort(Comparator.comparingLong(OutboxEvent::sequenceNo)); return List.copyOf(rows); }
    @Override public boolean markPublished(UUID id, String tok, int pt, long off, Instant at) {
        Timestamp ts = Timestamp.from(at != null ? at : clock.instant());
        return exec(OB_PU, ts, pt, off, ts, Objects.requireNonNull(id), toUuid(tok)) > 0; }
    @Override public boolean markFailed(UUID id, String tok, String err, Instant nx) {
        Instant now = clock.instant(); Timestamp ts = Timestamp.from(now);
        return exec(OB_FA, ts, Timestamp.from(nx != null ? nx : now.plusMillis(500L)),
            DeterministicEventId.sanitizeError(err), ts, Objects.requireNonNull(id), toUuid(tok)) > 0; }
    @Override public boolean releaseUnattemptedToPending(UUID id, String tok, Instant nx) {
        Instant now = clock.instant(); return exec(OB_RL, Timestamp.from(nx != null ? nx : now), Timestamp.from(now),
            Objects.requireNonNull(id), toUuid(tok)) > 0; }
    @Override public int recoverInterruptedInFlight(List<String> ps, String wid) {
        if (ps == null || ps.isEmpty()) { return 0; } Timestamp ts = Timestamp.from(clock.instant());
        return exec(OB_RC, ts, ts, ps.toArray(String[]::new), wid == null ? "" : wid, ts); }
    @Override public List<OutboxEvent> findEvents(
            String t, List<String> p, String tp, List<OutboxStatus> st, String a, String d, int lim) {
        List<Object> params = new ArrayList<>(); String w = obF(t, p, tp, st, a, d, params);
        params.add(Math.max(1, Math.min(lim, 500)));
        return OutboxSchemaMigrationRunner.withStmt(ds, "SELECT " + OB_C + " FROM public.invoice_outbox_events"
            + " WHERE " + w + " ORDER BY sequence_no ASC LIMIT ?", "Query events failed", params,
            PostgresInvoicingRepository::readEv); }
    @Override public OutboxStatusSummary getStatusSummary(String t, List<String> p, String a, String d) {
        List<Object> params = new ArrayList<>(); String w = obF(Objects.requireNonNull(t), p, null, null, a, d, params);
        return OutboxSchemaMigrationRunner.withStmt(ds, "SELECT status,COUNT(*) AS cnt FROM "
            + "public.invoice_outbox_events WHERE " + w + " GROUP BY status", "Summary failed", params, ps -> {
                Map<OutboxStatus, Long> c = new EnumMap<>(OutboxStatus.class); try (ResultSet r = ps.executeQuery()) {
                    while (r.next()) {
                        c.merge(OutboxStatus.valueOf(r.getString("status")), r.getLong("cnt"), Long::sum); } }
                return OutboxStatusSummary.fromCounts(c); }); }
    private Optional<InvoiceSagaService.IssuedInvoice> tryIssue(String t, String pid, GibInvoiceIssuerPort is,
            OutboxRepository ob, ObjectMapper m, String tp, int ma) {
        Optional<InvoiceSagaService.IssuedInvoice> already = findByPaymentId(t, pid);
        if (already.isPresent()) { return already; }
        CdrRow cdr = findCdr(CDR_S + "payment_id=? FOR UPDATE", t, pid); CapRow cap = findCap(t, pid);
        if (cdr == null || cap == null) { return Optional.empty(); } String ref = is.issueInvoiceReference(
            new GibInvoiceIssuerPort.GibIssueCommand(t, pid, cdr.c(), cap.m(), cap.cu()));
        Instant at = clock.instant(); String drv = InvoicingRepository.firstNonBlank(cdr.d(), cap.d());
        if (exec(INV_I, t, ref, pid, cdr.c(), drv, cap.m(), cap.cu(), cdr.k(), Timestamp.from(at)) == 0) {
            return findByPaymentId(t, pid); }
        var inv = new InvoiceSagaService.IssuedInvoice(ref, pid, cdr.c(), cap.m(), cap.cu(), at, drv, cdr.k());
        InvoicingRepository.stageOutbox(ob != null ? ob : this, m, t, inv, InvoicingRepository.firstNonBlank(
            cdr.cr(), cap.cr()), InvoicingRepository.firstNonBlank(cdr.tr(), cap.tr()), tp, ma);
        return Optional.of(inv); } private static void valCdr(CdrRow r, String p, String c) {
        if (!r.p().equals(p)) { throw new InvoiceConflictException("Conflicting paymentId for cdrId: " + c); }
        if (!r.c().equals(c)) { throw new InvoiceConflictException("Conflicting cdrId for paymentId: " + p); } }
    private static void addF(StringBuilder s, List<Object> p, String col, String v) {
        if (v != null && !v.isBlank()) { s.append(" AND ").append(col).append("=?"); p.add(v.trim()); } }
    private static String obF(
            String t, List<String> p, String tp, List<OutboxStatus> st, String a, String d, List<Object> params) {
        StringBuilder w = new StringBuilder("1=1"); addF(w, params, "tenant_id", t); addF(w, params, "topic", tp);
        addF(w, params, "aggregate_id", a); addF(w, params, "driver_ref", d);
        if (p != null && !p.isEmpty()) {
            w.append(" AND producer_service=ANY(?)"); params.add(p.toArray(String[]::new));
        }
        if (st != null && !st.isEmpty()) {
            w.append(" AND status=ANY(?)"); params.add(st.stream().map(OutboxStatus::name).toArray(String[]::new)); }
        return w.toString(); } private CdrRow findCdr(String sql, Object... p) {
        return q1(sql, "Query CDR failed", p, r -> new CdrRow(r.getString("payment_id"), r.getString("cdr_id"),
            r.getString("driver_ref"), numL(r, "kwh_millis"), r.getString("correlation_id"),
            r.getString("traceparent"))); } private CapRow findCap(String t, String p) {
        return q1(CAP_S, "Query capture failed", new Object[]{t, p}, r -> new CapRow(r.getLong("total_minor"),
            r.getString("currency").trim(), r.getString("driver_ref"), r.getString("correlation_id"),
            r.getString("traceparent"))); }
    private <T> T q1(String sql, String err, Object[] p, OutboxSchemaMigrationRunner.RsMap<T> fn) {
        return OutboxSchemaMigrationRunner.withStmt(ds, sql, err, Arrays.asList(p), ps -> {
            try (ResultSet rs = ps.executeQuery()) { return rs.next() ? fn.map(rs) : null; } }); }
    private List<InvoiceSagaService.IssuedInvoice> queryInv(String sql, List<Object> p) {
        return OutboxSchemaMigrationRunner.withStmt(ds, sql, "Query invoices failed", p, ps -> {
            List<InvoiceSagaService.IssuedInvoice> out = new ArrayList<>(); try (ResultSet r = ps.executeQuery()) {
                while (r.next()) { out.add(new InvoiceSagaService.IssuedInvoice(r.getString("invoice_id"),
                    r.getString("payment_id"), r.getString("cdr_id"), r.getLong("total_minor"),
                    r.getString("currency").trim(), r.getTimestamp("issued_at").toInstant(),
                    r.getString("driver_ref"), numL(r, "kwh_millis"))); } } return List.copyOf(out); }); }
    private static List<OutboxEvent> readEv(PreparedStatement ps) throws SQLException {
        List<OutboxEvent> rows = new ArrayList<>(); try (ResultSet r = ps.executeQuery()) { while (r.next()) {
            UUID cu = uuid(r, "claim_token"); Object pt = r.getObject("kafka_partition");
            rows.add(new OutboxEvent(uuid(r, "outbox_id"), r.getLong("sequence_no"), r.getString("producer_service"),
                r.getString("tenant_id"), r.getString("aggregate_type"), r.getString("aggregate_id"),
                r.getLong("aggregate_version"), r.getString("driver_ref"), uuid(r, "event_id"),
                r.getString("event_type"), r.getString("topic"), r.getString("partition_key"),
                r.getString("payload_json"), r.getString("headers_json"), r.getString("correlation_id"),
                r.getString("traceparent"), OutboxStatus.valueOf(r.getString("status")), r.getString("worker_id"),
                cu != null ? cu.toString() : null, ts(r, "claimed_at"), ts(r, "lease_expires_at"),
                r.getInt("attempts"), r.getInt("max_attempts"), ts(r, "next_attempt_at"), ts(r, "published_at"),
                pt == null ? null : ((Number) pt).intValue(), numL(r, "kafka_offset"), r.getString("last_error"),
                ts(r, "created_at"), ts(r, "updated_at"))); } } return List.copyOf(rows); }
    private static Long numL(ResultSet r, String c) throws SQLException {
        return r.getObject(c) instanceof Number n ? n.longValue() : null; }
    private static UUID uuid(ResultSet r, String c) throws SQLException { Object v = r.getObject(c);
        return v == null ? null : (v instanceof UUID u ? u : UUID.fromString(String.valueOf(v).trim())); }
    private static Instant ts(ResultSet r, String c) throws SQLException {
        Timestamp t = r.getTimestamp(c); return t == null ? null : t.toInstant(); }
    private static UUID toUuid(String tok) {
        try { return UUID.fromString(Objects.requireNonNull(tok, "claimToken").trim()); }
        catch (IllegalArgumentException ex) { return DeterministicEventId.fromCanonical("claim|" + tok); } }
    private int exec(String sql, Object... p) { return OutboxSchemaMigrationRunner.withStmt(
        ds, sql, "Update failed", Arrays.asList(p), PreparedStatement::executeUpdate); } }
