package com.evpnc.invoicing.outbox;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
/** Transactional outbox repository port supporting both PostgreSQL and in-memory modes. */
public interface OutboxRepository {
    record OutboxStatusSummary(long pendingCount, long inFlightCount, long failedCount,
            long deadLetterCount, long publishedCount, long unpublishedCount) {
        public static OutboxStatusSummary fromCounts(Map<OutboxStatus, Long> c) {
            long pe = c.getOrDefault(OutboxStatus.PENDING, 0L); long in = c.getOrDefault(OutboxStatus.IN_FLIGHT, 0L);
            long fa = c.getOrDefault(OutboxStatus.FAILED, 0L);
            return new OutboxStatusSummary(pe, in, fa, c.getOrDefault(OutboxStatus.DEAD_LETTER, 0L),
                c.getOrDefault(OutboxStatus.PUBLISHED, 0L), pe + in + fa); } }
    boolean insertIdempotent(OutboxEvent event);
    default List<OutboxEvent> claimBatch(
            List<String> producers, int batchSize, Duration lease, String worker, String token) {
        return claimBatch(null, Set.of(), producers, batchSize, lease, worker, token); }
    List<OutboxEvent> claimBatch(String tenantId, Set<String> excludedTenants,
            List<String> producers, int batchSize, Duration lease, String worker, String token);
    boolean markPublished(UUID outboxId, String claimToken, int partition, long offset, Instant publishedAt);
    boolean markFailed(UUID outboxId, String claimToken, String errorDetail, Instant nextAttemptAt);
    boolean releaseUnattemptedToPending(UUID outboxId, String claimToken, Instant nextAttemptAt);
    int recoverInterruptedInFlight(List<String> producers, String workerId);
    List<OutboxEvent> findEvents(String t, List<String> p, String topic,
        List<OutboxStatus> st, String aggId, String drv, int limit);
    OutboxStatusSummary getStatusSummary(String tenantId, List<String> producers, String aggregateId, String driverRef);
}
