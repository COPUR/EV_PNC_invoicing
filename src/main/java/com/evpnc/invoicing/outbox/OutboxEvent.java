package com.evpnc.invoicing.outbox;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
/** Immutable representation of one row in {@code public.invoice_outbox_events}. */
public record OutboxEvent(UUID outboxId, long sequenceNo, String producerService, String tenantId,
        String aggregateType, String aggregateId, long aggregateVersion, String driverRef, UUID eventId,
        String eventType, String topic, String partitionKey, String payloadJson, String headersJson,
        String correlationId, String traceparent, OutboxStatus status, String workerId, String claimToken,
        Instant claimedAt, Instant leaseExpiresAt, int attempts, int maxAttempts, Instant nextAttemptAt,
        Instant publishedAt, Integer kafkaPartition, Long kafkaOffset, String lastError,
        Instant createdAt, Instant updatedAt) { public OutboxEvent {
        Objects.requireNonNull(outboxId); Objects.requireNonNull(eventId); Objects.requireNonNull(payloadJson);
        Objects.requireNonNull(headersJson); Objects.requireNonNull(status); Objects.requireNonNull(nextAttemptAt);
        Objects.requireNonNull(createdAt); Objects.requireNonNull(updatedAt);
        if (aggregateVersion < 1L || attempts < 0 || maxAttempts < 0) { throw new IllegalArgumentException(); } }
    public static OutboxEvent pending(String p, String t, String at, String aid, long v, String d, UUID eid, String et,
            String tp, String pk, String pl, String hd, String corr, String tr, int ma, Instant ts) {
        return new OutboxEvent(UUID.randomUUID(), 0L, p, t, at, aid, v, d, eid, et, tp, pk, pl, hd, corr, tr,
            OutboxStatus.PENDING, null, null, null, null, 0, ma, ts, null, null, null, null, ts, ts); }
    public OutboxEvent withSeq(long seq) {
        return tx(seq, status, workerId, claimToken, claimedAt, leaseExpiresAt, attempts, nextAttemptAt, publishedAt,
            kafkaPartition, kafkaOffset, lastError, updatedAt); }
    public OutboxEvent claimed(String w, String tok, Instant now, Instant exp) {
        return tx(sequenceNo, OutboxStatus.IN_FLIGHT, w, tok, now, exp, attempts + 1, nextAttemptAt, publishedAt,
            kafkaPartition, kafkaOffset, lastError, now); }
    public OutboxEvent published(int pt, long off, Instant at) {
        return tx(sequenceNo, OutboxStatus.PUBLISHED, null, null, claimedAt, null, attempts, nextAttemptAt, at,
            pt, off, null, at); } public OutboxEvent failed(OutboxStatus st, Instant nxt, String err, Instant now) {
        return tx(sequenceNo, st, null, null, claimedAt, null, attempts, nxt, publishedAt,
            kafkaPartition, kafkaOffset, err, now); } public OutboxEvent released(Instant nxt, Instant now) {
        return tx(sequenceNo, OutboxStatus.PENDING, null, null, null, null, Math.max(0, attempts - 1), nxt,
            publishedAt, kafkaPartition, kafkaOffset, lastError, now); } public OutboxEvent recovered(Instant now) {
        return tx(sequenceNo, OutboxStatus.PENDING, null, null, claimedAt, null, attempts, now, publishedAt,
            kafkaPartition, kafkaOffset, lastError, now); }
    private OutboxEvent tx(long seq, OutboxStatus st, String w, String tok, Instant ct, Instant le, int att,
            Instant nr, Instant pt, Integer part, Long off, String err, Instant ut) {
        return new OutboxEvent(outboxId, seq, producerService, tenantId, aggregateType, aggregateId, aggregateVersion,
            driverRef, eventId, eventType, topic, partitionKey, payloadJson, headersJson, correlationId, traceparent,
            st, w, tok, ct, le, att, maxAttempts, nr, pt, part, off, err, createdAt, ut); } }
