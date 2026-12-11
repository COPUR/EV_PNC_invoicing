package com.evpnc.invoicing.outbox;
import java.util.Optional;
import java.util.UUID;
/** Port for publishing outbox events to Kafka and checking broker tail commits during recovery. */
public interface OutboxPublisher { PublishReceipt publish(OutboxEvent event);
    Optional<PublishReceipt> findPublishedEvent(String topic, String partitionKey, UUID eventId); void resetSession();
    record PublishReceipt(int partition, long offset) { } class OutboxPublishException extends RuntimeException {
        private static final long serialVersionUID = 1L; private final boolean brokerRetriable;
        public OutboxPublishException(String m, boolean r) { super(m); this.brokerRetriable = r; }
        public OutboxPublishException(String m, Throwable c, boolean r) { super(m, c); this.brokerRetriable = r; }
        public boolean isBrokerRetriable() { return brokerRetriable; } } }
