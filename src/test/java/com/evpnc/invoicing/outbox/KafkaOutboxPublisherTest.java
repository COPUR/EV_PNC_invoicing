package com.evpnc.invoicing.outbox;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.internals.AutoOffsetResetStrategy;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.DisconnectException;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;
class KafkaOutboxPublisherTest { private static final String TOPIC = "ev.invoice.invoice-state-changed.v1";
    @Test void buildsIdempotentPropsPublishesHeadersAndResetsOnFencing() {
        ObjectMapper om = new ObjectMapper();
        MockProducer<String, String> prod = new MockProducer<>(true, null, new StringSerializer(),
            new StringSerializer());
        MockConsumer<String, String> cons = new MockConsumer<>(AutoOffsetResetStrategy.EARLIEST.name());
        TopicPartition tp = new TopicPartition(TOPIC, 0);
        cons.updatePartitions(TOPIC, List.of(new PartitionInfo(TOPIC, 0, null, null, null)));
        cons.updateBeginningOffsets(Map.of(tp, 0L)); cons.updateEndOffsets(Map.of(tp, 2L));
        UUID eid = DeterministicEventId.forInvoiceStateChanged("t1", "pay-1", "GIB-pay-1", "ISSUED");
        cons.schedulePollTask(() -> {
            cons.addRecord(new ConsumerRecord<>(TOPIC, 0, 0L, "t1:pay-1", "{\"eventId\":\"other\"}"));
            cons.addRecord(new ConsumerRecord<>(TOPIC, 0, 1L, 0L, null, 0, 0, "t1:pay-1", "{\"eventId\":\""
                + eid + "\"}", new RecordHeaders(List.of(new RecordHeader("ce_id",
                    eid.toString().getBytes(StandardCharsets.UTF_8)))), Optional.empty())); });
        OutboxEvent ev = OutboxEvent.pending("invoicing", "t1", "INVOICE", "GIB-pay-1", 1L, "drv-1", eid,
            "InvoiceStateChanged", TOPIC, "t1:pay-1", "{\"eventId\":\"" + eid + "\"}", "{\"custom\":\"1\"}",
            "corr-1", null, 0, Instant.parse("2026-12-07T00:00:00Z")).withSeq(7L);
        try (KafkaOutboxPublisher p = new KafkaOutboxPublisher(
                om, "localhost:9092", "cid", 500, 500, 800, 500, 10L, () -> prod, () -> cons)) {
            Properties pp = p.buildProducerProperties();
            assertEquals("all", pp.get("acks")); assertEquals(true, pp.get("enable.idempotence"));
            assertEquals("read_committed", p.buildConsumerProperties().get("isolation.level"));
            assertEquals(0, p.publish(ev).partition());
            assertEquals("7", new String(prod.history().getFirst().headers().lastHeader("outbox_sequence_no").value(),
                StandardCharsets.UTF_8));
            assertEquals(1L, p.findPublishedEvent(TOPIC, "t1:pay-1", eid).orElseThrow().offset()); }
        try (KafkaOutboxPublisher blank = new KafkaOutboxPublisher(om, "", "", 100, 100, 100, 100, 5L)) {
            var ex = assertThrows(OutboxPublisher.OutboxPublishException.class, () -> blank.publish(ev));
            assertTrue(ex.isBrokerRetriable()); assertTrue(blank.findPublishedEvent(TOPIC, "t1:1", eid).isEmpty()); }
        AtomicInteger closes = new AtomicInteger();
        MockProducer<String, String> fenced = new MockProducer<>(true, null, new StringSerializer(),
                new StringSerializer()) {
            @Override public Future<RecordMetadata> send(ProducerRecord<String, String> r, Callback c) {
                return CompletableFuture.failedFuture(new ProducerFencedException("fenced")); }
            @Override public void close(Duration d) { closes.incrementAndGet(); }
        }; try (KafkaOutboxPublisher fp = new KafkaOutboxPublisher(
                om, "localhost:9092", "cid", 500, 500, 800, 500, 10L, () -> fenced, () -> cons)) {
            var ex = assertThrows(OutboxPublisher.OutboxPublishException.class, () -> fp.publish(ev));
            assertFalse(ex.isBrokerRetriable()); assertEquals(1, closes.get()); }
        assertTrue(KafkaOutboxPublisher.isRetriableKafkaThrowable(new DisconnectException("net"))); } }
