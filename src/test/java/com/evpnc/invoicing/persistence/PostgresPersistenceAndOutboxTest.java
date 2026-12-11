package com.evpnc.invoicing.persistence;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.evpnc.invoicing.GibInvoiceIssuerPort;
import com.evpnc.invoicing.InvoiceConflictException;
import com.evpnc.invoicing.outbox.DeterministicEventId;
import com.evpnc.invoicing.outbox.OutboxSchemaMigrationRunner;
import java.lang.reflect.Proxy;
import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.SimpleTransactionStatus;
import tools.jackson.databind.ObjectMapper;
class PostgresPersistenceAndOutboxTest { private record Q(String m, List<Map<String, Object>> r, int u) { }
    @Test void executesV1MigrationAndPostgresRepositoryTransactionsAndQueries() {
        Instant now = Instant.parse("2026-12-07T00:00:00Z"); Clock clk = Clock.fixed(now, ZoneId.of("UTC"));
        List<String> ddl = new ArrayList<>(); Deque<Q> q = new ArrayDeque<>(); AtomicBoolean fail = new AtomicBoolean();
        DataSource ds = stubDs(ddl, q, fail); PlatformTransactionManager tx = new PlatformTransactionManager() {
            @Override public TransactionStatus getTransaction(TransactionDefinition d) {
                return new SimpleTransactionStatus(); }
            @Override public void commit(TransactionStatus s) { }
            @Override public void rollback(TransactionStatus s) { }
        }; OutboxSchemaMigrationRunner.migrate(ds);
        assertTrue(ddl.stream().anyMatch(s -> s.contains("pg_advisory_xact_lock(748291045)")));
        assertTrue(ddl.stream().anyMatch(s -> s.contains("invoice_outbox_events")));
        PostgresInvoicingRepository repo = new PostgresInvoicingRepository(ds, tx, clk);
        ObjectMapper om = new ObjectMapper(); AtomicInteger gib = new AtomicInteger();
        GibInvoiceIssuerPort is = c -> { gib.incrementAndGet(); return "GIB-" + c.paymentId(); };
        String tp = InvoicingRepository.TOPIC_INVOICE_STATE_CHANGED;
        add(q, "pg_advisory", Map.of()); add(q, "invoice_cdr_events", 0); add(q, "INSERT INTO", 1);
        add(q, "invoice_records", 0); add(q, "invoice_cdr_events", Map.of("payment_id", "pay-1", "cdr_id", "cdr-1"));
        add(q, "invoice_payment_captured_events", 0);
        assertTrue(repo.recordCdrAndTryIssue(new InvoicingRepository.CdrEventCommand(
            "t1", "pay-1", "cdr-1", "drv-1", 1500L, "c1", null), is, repo, om, tp, 0).isEmpty());
        add(q, "pg_advisory", Map.of()); add(q, "invoice_payment_captured_events", 0); add(q, "INSERT INTO", 1);
        add(q, "invoice_records", 0); add(q, "invoice_cdr_events", Map.of("payment_id", "pay-1", "cdr_id", "cdr-1",
            "driver_ref", "drv-1", "kwh_millis", 1500L));
        add(q, "invoice_payment_captured_events", Map.of("total_minor", 5000L, "currency", "TRY"));
        add(q, "INSERT INTO", 1); add(q, "INSERT INTO", 1);
        assertEquals("GIB-pay-1", repo.recordCaptureAndTryIssue(new InvoicingRepository.PaymentCapturedCommand(
            "t1", "pay-1", 5000L, "TRY", "drv-1", now, "c1", null), is, repo, om, tp, 0) .orElseThrow().invoiceId());
        assertEquals(1, gib.get());
        add(q, "pg_advisory", Map.of()); add(q, "invoice_cdr_events", Map.of("payment_id", "pay-1", "cdr_id", "cdr-1"));
        add(q, "invoice_records", Map.of("invoice_id", "GIB-pay-1", "payment_id", "pay-1", "cdr_id", "cdr-1",
            "total_minor", 5000L, "currency", "TRY", "issued_at", Timestamp.from(now), "driver_ref", "drv-1",
            "kwh_millis", 1500L));
        assertEquals("GIB-pay-1", repo.recordCdrAndTryIssue(new InvoicingRepository.CdrEventCommand(
            "t1", "pay-1", "cdr-1", "drv-1", 1500L, "c1", null), is, repo, om, tp, 0).orElseThrow().invoiceId());
        assertEquals(1, gib.get());
        add(q, "pg_advisory", Map.of());
        add(q, "invoice_cdr_events", Map.of("payment_id", "pay-1", "cdr_id", "cdr-OTHER"));
        assertThrows(InvoiceConflictException.class, () -> repo.recordCdrAndTryIssue(
            new InvoicingRepository.CdrEventCommand("t1", "pay-1", "cdr-1", null, null, null, null),
            is, repo, om, tp, 0));
        UUID eid = DeterministicEventId.forInvoiceStateChanged("t1", "pay-1", "GIB-pay-1", "ISSUED");
        UUID oid = UUID.randomUUID();
        add(q, "RETURNING t.", Map.ofEntries(Map.entry("outbox_id", oid), Map.entry("sequence_no", 1L),
            Map.entry("producer_service", "invoicing"), Map.entry("tenant_id", "t1"),
            Map.entry("aggregate_type", "INVOICE"), Map.entry("aggregate_id", "GIB-pay-1"),
            Map.entry("aggregate_version", 1L), Map.entry("driver_ref", "drv-1"), Map.entry("event_id", eid),
            Map.entry("event_type", "InvoiceStateChanged"), Map.entry("topic", tp),
            Map.entry("partition_key", "t1:pay-1"), Map.entry("payload_json", "{}"), Map.entry("headers_json", "{}"),
            Map.entry("status", "IN_FLIGHT"), Map.entry("attempts", 1), Map.entry("max_attempts", 0),
            Map.entry("next_attempt_at", Timestamp.from(now)), Map.entry("created_at", Timestamp.from(now)),
            Map.entry("updated_at", Timestamp.from(now))));
        assertEquals(1, repo.claimBatch(List.of("invoicing"), 10, Duration.ofSeconds(5), "w1", "tok").size());
        add(q, "PUBLISHED", 1); assertTrue(repo.markPublished(oid, "tok", 0, 1L, now));
        add(q, "CASE", 1); assertTrue(repo.markFailed(oid, "tok", "https://u:p@k?t=x\nerr", null));
        add(q, "GREATEST", 1); assertTrue(repo.releaseUnattemptedToPending(oid, "tok", null));
        add(q, "worker_id=NULL", 2); assertEquals(2, repo.recoverInterruptedInFlight(List.of("invoicing"), "w1"));
        add(q, "GROUP BY", Map.of("status", "PENDING", "cnt", 3L));
        assertEquals(3L, repo.getStatusSummary("t1", List.of("invoicing"), null, null).pendingCount());
        fail.set(true);
        assertThrows(IllegalStateException.class, () -> repo.findInvoices("t1", "drv-1", "cdr-1", "pay-1"));
        var bf = new StaticListableBeanFactory(); InvoicingConfiguration cfg = new InvoicingConfiguration();
        var noDs = bf.getBeanProvider(DataSource.class);
        var noTx = bf.getBeanProvider(PlatformTransactionManager.class);
        assertThrows(IllegalStateException.class, () -> cfg.storeHolder(clk, noDs, noTx, true));
        assertFalse(cfg.storeHolder(clk, noDs, noTx, false).inv instanceof PostgresInvoicingRepository);
        assertEquals(8, eid.version()); assertEquals(2, eid.variant());
        assertNotEquals(eid, DeterministicEventId.forInvoiceStateChanged("t1", "pay-2", "GIB-pay-2", "ISSUED"));
        assertEquals("https://h/x", DeterministicEventId.sanitizeError("https://u:p@h/x?a=b"));
        assertTrue(DeterministicEventId.resolveTraceparent(null).startsWith("00-")); }
    private static void add(Deque<Q> q, String m, int u) { q.add(new Q(m, List.of(), u)); }
    private static void add(Deque<Q> q, String m, Map<String, Object> r) { q.add(new Q(m, List.of(r), 0)); }
    private static DataSource stubDs(List<String> ddl, Deque<Q> q, AtomicBoolean fail) {
        return (DataSource) Proxy.newProxyInstance(DataSource.class.getClassLoader(), new Class<?>[]{DataSource.class},
            (p, m, a) -> "getConnection".equals(m.getName()) ? stubConn(ddl, q, fail) : null); }
    private static Connection stubConn(List<String> ddl, Deque<Q> q, AtomicBoolean fail) {
        return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
            (p, m, a) -> switch (m.getName()) { case "getAutoCommit" -> true;
                case "createStatement" -> Proxy.newProxyInstance(Statement.class.getClassLoader(),
                    new Class<?>[]{Statement.class}, (sp, sm, sa) -> "execute".equals(sm.getName())
                        ? ddl.add((String) sa[0]) : null); case "prepareStatement" -> stubPs((String) a[0], q, fail);
                case "createArrayOf" -> Proxy.newProxyInstance(Array.class.getClassLoader(),
                    new Class<?>[]{Array.class}, (ap, am, aa) -> null); default -> null; }); }
    private static PreparedStatement stubPs(String sql, Deque<Q> q, AtomicBoolean fail) {
        return (PreparedStatement) Proxy.newProxyInstance(PreparedStatement.class.getClassLoader(),
            new Class<?>[]{PreparedStatement.class}, (p, m, a) -> {
                if (fail.get() && ("executeQuery".equals(m.getName()) || "executeUpdate".equals(m.getName()))) {
                    throw new SQLException("boom"); } return switch (m.getName()) { case "executeQuery" -> {
                        Q st = q.poll();
                        if (st == null || !sql.contains(st.m())) { throw new IllegalStateException("SQL: " + sql); }
                        yield stubRs(st.r()); }
                    case "executeUpdate" -> { Q st = q.poll(); yield st == null ? 0 : st.u(); } default -> null; };
            }); } private static ResultSet stubRs(List<Map<String, Object>> rows) { int[] idx = {-1};
        return (ResultSet) Proxy.newProxyInstance(ResultSet.class.getClassLoader(), new Class<?>[]{ResultSet.class},
            (p, m, a) -> { if ("next".equals(m.getName())) { return ++idx[0] < rows.size(); }
                if ("close".equals(m.getName())) { return null; } Object v = rows.get(idx[0]).get((String) a[0]);
                return switch (m.getName()) { case "getString" -> v == null ? null : String.valueOf(v);
                    case "getLong" -> v instanceof Number n ? n.longValue() : 0L;
                    case "getInt" -> v instanceof Number n ? n.intValue() : 0; case "getTimestamp" -> (Timestamp) v;
                    default -> v; }; }); } }
