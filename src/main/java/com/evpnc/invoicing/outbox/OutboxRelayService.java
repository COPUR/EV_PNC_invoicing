package com.evpnc.invoicing.outbox;
import jakarta.annotation.PreDestroy;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
/** Single-flight outbox relay worker with lease recovery, tail deduplication, fail-fast, and restart controls. */
public class OutboxRelayService implements AutoCloseable { private static final String SERVICE = "invoicing";
    private static final Logger LOG = LoggerFactory.getLogger(OutboxRelayService.class);
    private final OutboxRepository repo; private final OutboxPublisher pub; private final Clock clock;
    private final List<String> producers; private final boolean enabled; private final long pollMs;
    private final int batchSize; private final Duration lease; private final long retryMs;
    private final long maxRetryMs; private final String workerId;
    private final ReentrantLock lock = new ReentrantLock();
    private final AtomicReference<OutboxRelayState> state = new AtomicReference<>(OutboxRelayState.RUNNING);
    private final AtomicLong gen = new AtomicLong(1L); private final AtomicBoolean abort = new AtomicBoolean(false);
    private final AtomicBoolean stopped = new AtomicBoolean(false);
    private final Set<String> pausedTenants = ConcurrentHashMap.newKeySet();
    private volatile ScheduledExecutorService scheduler;
    public OutboxRelayService(OutboxRepository repo, OutboxPublisher pub, Clock clock, List<String> ps,
            boolean enabled, long pollMs, int batchSize, int leaseSec, long retryMs, long maxRetryMs, String workerId) {
        this.repo = Objects.requireNonNull(repo); this.pub = Objects.requireNonNull(pub);
        this.clock = Objects.requireNonNull(clock);
        this.producers = (ps == null || ps.isEmpty()) ? List.of(SERVICE) : List.copyOf(ps);
        this.enabled = enabled; this.pollMs = Math.max(50L, pollMs);
        this.batchSize = Math.max(1, Math.min(batchSize, 500)); this.lease = Duration.ofSeconds(Math.max(2, leaseSec));
        this.retryMs = Math.max(0L, retryMs); this.maxRetryMs = Math.max(this.retryMs, maxRetryMs);
        this.workerId = (workerId == null || workerId.isBlank())
            ? "invoicing-" + UUID.randomUUID().toString().substring(0, 8) : workerId.trim(); }
    @EventListener(ApplicationReadyEvent.class) public void onApplicationReady() {
        try { repo.recoverInterruptedInFlight(producers, workerId); }
        catch (RuntimeException ex) { LOG.warn("Outbox startup recovery deferred: {}", ex.getMessage()); }
        if (enabled && scheduler == null && !stopped.get()) { synchronized (this) {
                if (scheduler == null && !stopped.get() && state.get() != OutboxRelayState.STOPPED) {
                    var ex = Executors.newSingleThreadScheduledExecutor(
                        Thread.ofVirtual().name("con-invoicing-outbox-relay-", 0).factory());
                    ex.scheduleWithFixedDelay(this::pollOnceSafely, pollMs, pollMs, TimeUnit.MILLISECONDS);
                    this.scheduler = ex; } } } }
    @PreDestroy @Override public void close() {
        stopped.set(true); abort.set(true); state.set(OutboxRelayState.STOPPED);
        ScheduledExecutorService ex = this.scheduler;
        if (ex != null) { ex.shutdown(); try { if (!ex.awaitTermination(3L, TimeUnit.SECONDS)) { ex.shutdownNow(); } }
            catch (InterruptedException ie) { Thread.currentThread().interrupt(); ex.shutdownNow(); } } }
    public void pollOnceSafely() {
        if (stopped.get() || state.get() != OutboxRelayState.RUNNING || abort.get()) { return; } try {
            lock.lock();
            try { if (!stopped.get() && state.get() == OutboxRelayState.RUNNING) { runFlush(null, null, true); } }
            finally { lock.unlock(); }
        } catch (RuntimeException ex) { LOG.warn("Outbox background poll failed: {}", ex.getMessage()); } }
    public OutboxRelayState currentState() { return stopped.get() ? OutboxRelayState.STOPPED : state.get(); }
    public long currentGeneration() { return gen.get(); }
    public OutboxRelayStatusView pause(String t) {
        lock.lock(); try { if (!stopped.get()) {
                if (t != null) { pausedTenants.add(t); }
                else { abort.set(true); state.set(OutboxRelayState.PAUSED); } }
            return getStatus(t, null, null); } finally { lock.unlock(); } }
    public OutboxRelayStatusView resume(String t) {
        lock.lock(); try { if (t != null) { pausedTenants.remove(t); }
            if (!stopped.get() && pausedTenants.isEmpty()) {
                abort.set(false); state.set(OutboxRelayState.RUNNING); }
            return getStatus(t, null, null); } finally { lock.unlock(); } }
    public OutboxRelayStatusView getStatus(String t, String a, String d) {
        var s = repo.getStatusSummary(t, producers, a, d);
        return new OutboxRelayStatusView(SERVICE, t, effectiveState(t), gen.get(), s.pendingCount(),
            s.inFlightCount(), s.failedCount(), s.deadLetterCount(), s.publishedCount(), s.unpublishedCount()); }
    public List<OutboxEvent> findEvents(String t, String tp, List<OutboxStatus> st, String a, String d, int lim) {
        return repo.findEvents(t, producers, tp, st, a, d, lim); }
    public FlushResult flush(String t, Integer max) {
        lock.lock(); try { OutboxRelayState cur = effectiveState(t);
            if (stopped.get() || cur == OutboxRelayState.STOPPED || cur == OutboxRelayState.RESTARTING) {
                return new FlushResult(SERVICE, cur, gen.get(), 0, 0, 0, unpub(t), List.of()); }
            return runFlush(t, max, false); } finally { lock.unlock(); } }
    public RestartResult restart(String t, boolean flushNow) {
        if (stopped.get()) {
            return new RestartResult(SERVICE, OutboxRelayState.STOPPED, gen.get(), 0, 0, unpub(t), List.of()); }
        abort.set(true); lock.lock(); try {
            if (stopped.get()) { state.set(OutboxRelayState.STOPPED);
                return new RestartResult(SERVICE, OutboxRelayState.STOPPED, gen.get(),
                    0, 0, unpub(t), List.of()); }
            state.set(OutboxRelayState.RESTARTING); pub.resetSession();
            int rec = repo.recoverInterruptedInFlight(producers, workerId);
            long g = gen.incrementAndGet();
            if (t != null) { pausedTenants.remove(t); }
            abort.set(false); state.set(OutboxRelayState.RUNNING);
            FlushResult fr = flushNow ? runFlush(t, null, false)
                : new FlushResult(SERVICE, effectiveState(t), g, 0, 0, 0, unpub(t), List.of());
            return new RestartResult(SERVICE, effectiveState(t), g, rec, fr.publishedCount(),
                fr.unpublishedCount(), fr.events()); } finally { lock.unlock(); } }
    private OutboxRelayState effectiveState(String t) {
        if (stopped.get() || state.get() == OutboxRelayState.STOPPED) { return OutboxRelayState.STOPPED; }
        if (state.get() == OutboxRelayState.RESTARTING) { return OutboxRelayState.RESTARTING; }
        return (t != null && pausedTenants.contains(t)) ? OutboxRelayState.PAUSED : state.get(); }
    private long unpub(String t) {
        return t == null ? 0L : repo.getStatusSummary(t, producers, null, null).unpublishedCount(); }
    private FlushResult runFlush(String t, Integer max, boolean pauseStop) {
        boolean cap = max != null && max > 0; int rem = cap ? Math.min(max, 500) : Integer.MAX_VALUE;
        int claimedN = 0; int pubN = 0; int failN = 0;
        List<OutboxEvent> ev = new ArrayList<>(); Set<String> blk = new HashSet<>();
        for (int it = 0; it < (cap ? 10 : 25) && rem > 0 && !abort(t, pauseStop); it++) {
            Set<String> excluded = t == null ? Set.copyOf(pausedTenants) : Set.of();
            String tok = UUID.randomUUID().toString(); var batch = repo.claimBatch(t, excluded,
                producers, cap ? Math.min(batchSize, rem) : batchSize, lease, workerId, tok);
            if (batch.isEmpty()) { break; }
            claimedN += batch.size(); rem = cap ? rem - batch.size() : rem; boolean stop = false;
            for (int i = 0; i < batch.size(); i++) {
                OutboxEvent r = batch.get(i); String k = r.topic() + "|" + r.partitionKey();
                if (abort(t, pauseStop) || (pauseStop && pausedTenants.contains(r.tenantId()))) {
                    rel(batch, i, tok, clock.instant()); stop = true; break; }
                if (blk.contains(k)) { repo.releaseUnattemptedToPending(r.outboxId(), tok, nxt(r)); continue; } try {
                    var rec = r.attempts() > 1 ? pub.findPublishedEvent(r.topic(), r.partitionKey(), r.eventId())
                        .orElseGet(() -> pub.publish(r)) : pub.publish(r); Instant at = clock.instant();
                    if (repo.markPublished(r.outboxId(), tok, rec.partition(), rec.offset(), at)) { pubN++;
                        if (t == null || t.equals(r.tenantId())) {
                            ev.add(r.published(rec.partition(), rec.offset(), at)); } }
                } catch (RuntimeException ex) { failN++; Instant now = clock.instant(); Instant nx = nxt(r);
                    String err = ex.getMessage() != null ? ex.getMessage() : ex.getClass().getSimpleName();
                    repo.markFailed(r.outboxId(), tok, err, nx); if (t == null || t.equals(r.tenantId())) {
                        boolean d = r.maxAttempts() > 0 && r.attempts() >= r.maxAttempts();
                        ev.add(r.failed(d ? OutboxStatus.DEAD_LETTER : OutboxStatus.FAILED, d ? now : nx,
                            DeterministicEventId.sanitizeError(err), now)); }
                    if ((ex instanceof OutboxPublisher.OutboxPublishException o && o.isBrokerRetriable())
                            || KafkaOutboxPublisher.isRetriableKafkaThrowable(ex)) {
                        rel(batch, i + 1, tok, nx); stop = true; break; } blk.add(k); } }
            if (stop || abort(t, pauseStop)) { break; } }
        return new FlushResult(SERVICE, effectiveState(t), gen.get(), claimedN, pubN, failN, unpub(t),
                List.copyOf(ev)); }
    private Instant nxt(OutboxEvent r) {
        return clock.instant().plusMillis(DeterministicEventId.backoffMs(r.attempts(), retryMs, maxRetryMs)); }
    private void rel(List<OutboxEvent> b, int s, String tk, Instant nx) {
        for (int j = s; j < b.size(); j++) { repo.releaseUnattemptedToPending(b.get(j).outboxId(), tk, nx); } }
    private boolean abort(String t, boolean ps) { OutboxRelayState c = effectiveState(t);
        return stopped.get() || c == OutboxRelayState.RESTARTING || c == OutboxRelayState.STOPPED
            || (ps && (c == OutboxRelayState.PAUSED || abort.get())); }
    public record OutboxRelayStatusView(String service, String tenantId, OutboxRelayState relayState, long generation,
        long pendingCount, long inFlightCount, long failedCount, long deadLetterCount, long publishedCount,
        long unpublishedCount) { }
    public record FlushResult(String service, OutboxRelayState relayState, long generation, int claimedCount,
        int publishedCount, int failedCount, long unpublishedCount, List<OutboxEvent> events) { }
    public record RestartResult(String service, OutboxRelayState relayState, long generation, int recoveredCount,
        int publishedCount, long unpublishedCount, List<OutboxEvent> events) { } }
