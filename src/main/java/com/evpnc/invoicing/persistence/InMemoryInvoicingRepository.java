package com.evpnc.invoicing.persistence;
import com.evpnc.invoicing.GibInvoiceIssuerPort;
import com.evpnc.invoicing.InvoiceConflictException;
import com.evpnc.invoicing.InvoiceSagaService;
import com.evpnc.invoicing.outbox.DeterministicEventId;
import com.evpnc.invoicing.outbox.OutboxEvent;
import com.evpnc.invoicing.outbox.OutboxRepository;
import com.evpnc.invoicing.outbox.OutboxStatus;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import tools.jackson.databind.ObjectMapper;
/** Thread-safe in-memory {@link InvoicingRepository} and {@link OutboxRepository} for local/test fallback. */
public class InMemoryInvoicingRepository implements InvoicingRepository, OutboxRepository {
    private record Key(String t, String p) { } private record CdrKey(String t, String c) { }
    private record Cdr(String c, String d, Long k, String cr, String tr) { }
    private record Cap(long m, String cu, String d, String cr, String tr) { }
    private final Clock clock; private final Object lock = new Object();
    private final Map<Key, Cdr> cdrs = new LinkedHashMap<>();
    private final Map<CdrKey, String> pbc = new LinkedHashMap<>();
    private final Map<Key, Cap> caps = new LinkedHashMap<>();
    private final Map<Key, InvoiceSagaService.IssuedInvoice> issued = new LinkedHashMap<>();
    private final AtomicLong seqGen = new AtomicLong();
    private final Map<UUID, OutboxEvent> ob = new LinkedHashMap<>(); private final Set<UUID> seen = new HashSet<>();
    public InMemoryInvoicingRepository(Clock clock) { this.clock = Objects.requireNonNull(clock); }
    @Override public Optional<InvoiceSagaService.IssuedInvoice> recordCdrAndTryIssue(CdrEventCommand c,
            GibInvoiceIssuerPort is, OutboxRepository o, ObjectMapper m, String tp, int ma) { synchronized (lock) {
            CdrKey ck = new CdrKey(c.tenantId(), c.cdrId()); String mp = pbc.get(ck);
            if (mp != null && !mp.equals(c.paymentId())) {
                throw new InvoiceConflictException("Conflicting paymentId for cdrId: " + c.cdrId()); }
            Key k = new Key(c.tenantId(), c.paymentId()); Cdr ex = cdrs.get(k);
            if (ex != null && !ex.c().equals(c.cdrId())) {
                throw new InvoiceConflictException("Conflicting cdrId for paymentId: " + c.paymentId());
            } else if (ex == null) { pbc.put(ck, c.paymentId());
                cdrs.put(k, new Cdr(c.cdrId(), c.driverRef(), c.kwhMillis(), c.correlationId(), c.traceparent())); }
            return tryIssueLocked(k, is, o, m, tp, ma); } }
    @Override public Optional<InvoiceSagaService.IssuedInvoice> recordCaptureAndTryIssue(PaymentCapturedCommand c,
            GibInvoiceIssuerPort is, OutboxRepository o, ObjectMapper m, String tp, int ma) { synchronized (lock) {
            Key k = new Key(c.tenantId(), c.paymentId()); Cap ex = caps.get(k);
            if (ex != null && (ex.m() != c.totalMinor() || !ex.cu().equals(c.currency()))) {
                throw new InvoiceConflictException("Conflicting capture for paymentId: " + c.paymentId());
            } else if (ex == null) { caps.put(k, new Cap(
                    c.totalMinor(), c.currency(), c.driverRef(), c.correlationId(), c.traceparent())); }
            return tryIssueLocked(k, is, o, m, tp, ma); } }
    @Override public Optional<InvoiceSagaService.IssuedInvoice> findByPaymentId(String t, String p) {
        synchronized (lock) { return Optional.ofNullable(issued.get(new Key(t, p))); } }
    @Override public List<InvoiceSagaService.IssuedInvoice> findInvoices(String t, String d, String c, String p) {
        String nd = b2n(d); String nc = b2n(c); String np = b2n(p); synchronized (lock) {
            return issued.entrySet().stream().filter(e -> e.getKey().t().equals(t)).map(Map.Entry::getValue)
                .filter(i -> (nd == null || nd.equals(i.driverRef()))
                    && (nc == null || nc.equals(i.cdrId())) && (np == null || np.equals(i.paymentId())))
                .sorted(Comparator.comparing(InvoiceSagaService.IssuedInvoice::issuedAt).reversed()
                    .thenComparing(InvoiceSagaService.IssuedInvoice::invoiceId)).toList(); } }
    @Override public boolean insertIdempotent(OutboxEvent e) {
        Objects.requireNonNull(e); synchronized (lock) { if (!seen.add(e.eventId())) { return false; }
            long sq = e.sequenceNo() > 0L ? e.sequenceNo() : seqGen.incrementAndGet();
            seqGen.accumulateAndGet(sq, Math::max); ob.put(e.outboxId(), e.withSeq(sq)); return true; } }
    @Override public List<OutboxEvent> claimBatch(String tenantId, Set<String> excludedTenants,
            List<String> ps, int bs, Duration lease, String wid, String tok) {
        if (bs <= 0 || ps == null || ps.isEmpty()) { return List.of(); }
        String nt = (tenantId == null || tenantId.isBlank()) ? null : tenantId.trim().toLowerCase(Locale.ROOT);
        Set<String> ex = new HashSet<>();
        if (excludedTenants != null) {
            for (String s : excludedTenants) { if (s != null && !s.isBlank()) {
                ex.add(s.trim().toLowerCase(Locale.ROOT)); } } }
        Objects.requireNonNull(lease); Objects.requireNonNull(wid); Objects.requireNonNull(tok); synchronized (lock) {
            Instant now = clock.instant(); Instant exp = now.plus(lease); Set<String> pset = Set.copyOf(ps);
            var snap = ob.values().stream().sorted(Comparator.comparingLong(OutboxEvent::sequenceNo)).toList();
            List<OutboxEvent> out = new ArrayList<>(); for (OutboxEvent c : snap) { if (out.size() >= bs) { break; }
                String ct = c.tenantId() == null ? null : c.tenantId().trim().toLowerCase(Locale.ROOT);
                if ((nt != null && !nt.equals(ct)) || (ct != null && ex.contains(ct))) { continue; }
                if (claimable(c, pset, now) && snap.stream().noneMatch(p -> p.sequenceNo() < c.sequenceNo()
                        && p.status().isUnpublished() && p.topic().equals(c.topic())
                        && p.partitionKey().equals(c.partitionKey()))) {
                    OutboxEvent u = c.claimed(wid, tok, now, exp); ob.put(u.outboxId(), u); out.add(u); } }
            return List.copyOf(out); } }
    @Override public boolean markPublished(UUID id, String tok, int pt, long off, Instant at) {
        synchronized (lock) { OutboxEvent c = cl(id, tok); if (c == null) { return false; }
            ob.put(id, c.published(pt, off, at != null ? at : clock.instant())); return true; } }
    @Override public boolean markFailed(UUID id, String tok, String err, Instant nx) {
        synchronized (lock) { OutboxEvent c = cl(id, tok); if (c == null) { return false; }
            Instant now = clock.instant(); boolean d = c.maxAttempts() > 0 && c.attempts() >= c.maxAttempts();
            Instant eff = d ? now : (nx != null ? nx
                : now.plusMillis(DeterministicEventId.backoffMs(c.attempts(), 500L, 5000L)));
            ob.put(id, c.failed(d ? OutboxStatus.DEAD_LETTER : OutboxStatus.FAILED,
                eff, DeterministicEventId.sanitizeError(err), now)); return true; } }
    @Override public boolean releaseUnattemptedToPending(UUID id, String tok, Instant nx) {
        synchronized (lock) { OutboxEvent c = cl(id, tok); if (c == null) { return false; }
            Instant now = clock.instant(); ob.put(id, c.released(nx != null ? nx : now, now)); return true; } }
    @Override public int recoverInterruptedInFlight(List<String> ps, String wid) {
        if (ps == null || ps.isEmpty()) { return 0; } synchronized (lock) {
            Instant now = clock.instant(); Set<String> pset = Set.copyOf(ps); int n = 0; for (var e : ob.entrySet()) {
                OutboxEvent c = e.getValue();
                if (c.status() == OutboxStatus.IN_FLIGHT && pset.contains(c.producerService()) && (Objects.equals(wid,
                        c.workerId()) || (c.leaseExpiresAt() != null && !c.leaseExpiresAt().isAfter(now)))) {
                    e.setValue(c.recovered(now)); n++; } } return n; } }
    @Override public List<OutboxEvent> findEvents(
            String t, List<String> p, String tp, List<OutboxStatus> st, String a, String d, int lim) {
        Set<String> ps = p == null || p.isEmpty() ? null : Set.copyOf(p);
        Set<OutboxStatus> ss = st == null || st.isEmpty() ? null : Set.copyOf(st);
        String nt = b2n(tp); String na = b2n(a); String nd = b2n(d); synchronized (lock) {
            return ob.values().stream().filter(e -> matches(e, t, ps, na, nd)).filter(e -> nt == null
                || e.topic().equals(nt)).filter(e -> ss == null || ss.contains(e.status())).sorted(
                    Comparator.comparingLong(OutboxEvent::sequenceNo)).limit(Math.max(1, Math.min(lim, 500))).toList();
        } }
    @Override public OutboxStatusSummary getStatusSummary(String t, List<String> p, String a, String d) {
        Objects.requireNonNull(t); Set<String> ps = p == null || p.isEmpty() ? null : Set.copyOf(p);
        String na = b2n(a); String nd = b2n(d); synchronized (lock) {
            Map<OutboxStatus, Long> c = new EnumMap<>(OutboxStatus.class); for (OutboxEvent e : ob.values()) {
                if (matches(e, t, ps, na, nd)) { c.merge(e.status(), 1L, Long::sum); } }
            return OutboxStatusSummary.fromCounts(c); } }
    private Optional<InvoiceSagaService.IssuedInvoice> tryIssueLocked(
            Key k, GibInvoiceIssuerPort is, OutboxRepository o, ObjectMapper m, String tp, int ma) {
        InvoiceSagaService.IssuedInvoice ex = issued.get(k); if (ex != null) { return Optional.of(ex); }
        Cdr cdr = cdrs.get(k); Cap cap = caps.get(k); if (cdr == null || cap == null) { return Optional.empty(); }
        String ref = is.issueInvoiceReference(
            new GibInvoiceIssuerPort.GibIssueCommand(k.t(), k.p(), cdr.c(), cap.m(), cap.cu()));
        Instant now = clock.instant();
        var cr = new InvoiceSagaService.IssuedInvoice(ref, k.p(), cdr.c(), cap.m(), cap.cu(), now,
            InvoicingRepository.firstNonBlank(cdr.d(), cap.d()), cdr.k()); issued.put(k, cr);
        InvoicingRepository.stageOutbox(o != null ? o : this, m, k.t(), cr,
            InvoicingRepository.firstNonBlank(cdr.cr(), cap.cr()),
            InvoicingRepository.firstNonBlank(cdr.tr(), cap.tr()), tp, ma); return Optional.of(cr); }
    private OutboxEvent cl(UUID id, String tok) { OutboxEvent c = ob.get(Objects.requireNonNull(id));
        return (c == null || c.status() != OutboxStatus.IN_FLIGHT
            || !Objects.requireNonNull(tok).equals(c.claimToken())) ? null : c; }
    private static String b2n(String s) { return (s == null || s.isBlank()) ? null : s.trim(); }
    private static boolean matches(OutboxEvent e, String t, Set<String> p, String a, String d) {
        return (t == null || e.tenantId().equals(t)) && (p == null || p.contains(e.producerService()))
            && (a == null || a.equals(e.aggregateId())) && (d == null || d.equals(e.driverRef())); }
    private static boolean claimable(OutboxEvent e, Set<String> p, Instant now) {
        return p.contains(e.producerService()) && (((e.status() == OutboxStatus.PENDING
            || e.status() == OutboxStatus.FAILED) && !e.nextAttemptAt().isAfter(now))
            || (e.status() == OutboxStatus.IN_FLIGHT && e.leaseExpiresAt() != null
                && !e.leaseExpiresAt().isAfter(now))); } }
