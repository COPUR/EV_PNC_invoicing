package com.evpnc.invoicing.outbox;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.evpnc.invoicing.persistence.InMemoryInvoicingRepository;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;
class OutboxRelayServiceTest { private static final String TOPIC = "ev.invoice.invoice-state-changed.v1";
    @Test void enforcesHolOrderingTailDedupDeadLetterAndLifecycleControls() {
        Instant t0 = Instant.parse("2026-12-07T00:00:00Z"); AtomicReference<Instant> now = new AtomicReference<>(t0);
        Clock clk = new Clock() { @Override public ZoneId getZone() { return ZoneId.of("UTC"); }
            @Override public Clock withZone(ZoneId z) { return this; }
            @Override public Instant instant() { return now.get(); } };
        InMemoryInvoicingRepository repo = new InMemoryInvoicingRepository(clk);
        UUID e1 = UUID.randomUUID(); UUID e2 = UUID.randomUUID(); UUID e3 = UUID.randomUUID();
        repo.insertIdempotent(ev("t1", "GIB-p1", e1, "t1:p1", 0, t0));
        repo.insertIdempotent(ev("t1", "GIB-p1", e2, "t1:p1", 0, t0));
        repo.insertIdempotent(ev("t1", "GIB-p2", e3, "t1:p2", 1, t0));
        AtomicBoolean failBroker = new AtomicBoolean(true); AtomicInteger resetCount = new AtomicInteger();
        List<UUID> pubIds = new ArrayList<>(); OutboxPublisher pub = new OutboxPublisher() {
            @Override public PublishReceipt publish(OutboxEvent event) {
                if (failBroker.get()) { throw new OutboxPublishException("broker down", true); }
                if (event.eventId().equals(e3)) { throw new OutboxPublishException("bad payload", false); }
                pubIds.add(event.eventId()); return new PublishReceipt(0, pubIds.size()); }
            @Override public Optional<PublishReceipt> findPublishedEvent(String tp, String pk, UUID id) {
                return id.equals(e1) ? Optional.of(new PublishReceipt(0, 99L)) : Optional.empty(); }
            @Override public void resetSession() { resetCount.incrementAndGet(); }
        }; OutboxRelayService closedRef;
        try (OutboxRelayService relay = new OutboxRelayService(
                repo, pub, clk, List.of("invoicing"), false, 100L, 10, 5, 500L, 5000L, "w-1")) {
            closedRef = relay;
            relay.onApplicationReady(); var r1 = relay.flush("t1", null); assertEquals(1, r1.failedCount());
            assertEquals(3L, r1.unpublishedCount());
            assertEquals(OutboxRelayState.PAUSED, relay.pause("t1").relayState()); relay.pollOnceSafely();
            assertEquals(OutboxRelayState.RUNNING, relay.resume("t1").relayState()); failBroker.set(false);
            now.set(t0.plusSeconds(1));
            var r2 = relay.flush("t1", 10); assertTrue(r2.publishedCount() >= 2);
            assertTrue(pubIds.contains(e2) && !pubIds.contains(e1)); var st = relay.getStatus("t1", null, null);
            assertEquals(1L, st.deadLetterCount()); assertEquals(2L, st.publishedCount());
            assertEquals(1, relay.findEvents("t1", TOPIC, List.of(OutboxStatus.DEAD_LETTER), null, null, 10).size());
            var rst = relay.restart("t1", false);
            assertEquals(2L, rst.generation()); assertEquals(1, resetCount.get());
            assertEquals(0, relay.restart("t1", true).publishedCount());
            UUID eT2 = UUID.randomUUID();
            repo.insertIdempotent(ev("t1", "GIB-p3", UUID.randomUUID(), "t1:p3", 0, t0));
            repo.insertIdempotent(ev("t2", "GIB-p4", eT2, "t2:p4", 0, t0));
            relay.pause("t1"); relay.pollOnceSafely();
            assertEquals(1L, relay.getStatus("t1", null, null).pendingCount());
            assertEquals(0L, relay.getStatus("t2", null, null).pendingCount());
            repo.insertIdempotent(ev("t2", "GIB-p5", UUID.randomUUID(), "t2:p5", 0, t0));
            assertEquals(1, relay.flush("t1", 10).publishedCount());
            assertEquals(1L, relay.getStatus("t2", null, null).pendingCount()); }
        assertEquals(OutboxRelayState.STOPPED, closedRef.restart("t1", true).relayState());
        var tp0 = new TopicPartition(TOPIC, 0); var tp1 = new TopicPartition(TOPIC, 1);
        UUID uId = UUID.randomUUID();
        var crec = new ConsumerRecord<>(TOPIC, 0, 4L, "k", "{}");
        crec.headers().add("ce_id", uId.toString().getBytes(StandardCharsets.UTF_8));
        @SuppressWarnings("unchecked") Producer<String, String> p0 = (Producer<String, String>) Proxy.newProxyInstance(
            Producer.class.getClassLoader(), new Class<?>[] {Producer.class},
            (px, m, a) -> CompletableFuture.failedFuture(new IllegalStateException()));
        @SuppressWarnings("unchecked") Consumer<String, String> c0 = (Consumer<String, String>) Proxy.newProxyInstance(
            Consumer.class.getClassLoader(), new Class<?>[] {Consumer.class}, (px, m, a) -> switch (m.getName()) {
                case "partitionsFor" -> List.of(new PartitionInfo(TOPIC, 1, null, null, null),
                    new PartitionInfo(TOPIC, 0, null, null, null));
                case "beginningOffsets" -> Map.of(tp0, 0L, tp1, 0L); case "endOffsets" -> Map.of(tp0, 5L, tp1, 0L);
                case "poll" -> new ConsumerRecords<>(Map.of(tp0, List.of(crec)), Map.of());
                case "position" -> 5L; default -> null; });
        try (var kp = new KafkaOutboxPublisher(new ObjectMapper(), "localhost:9092", "ci", 500, 500, 500, 500, 50,
                () -> p0, () -> c0)) {
            for (int i = 0; i < 16; i++) {
                String k = "key-" + i;
                if (org.apache.kafka.common.utils.Utils.toPositive(
                        org.apache.kafka.common.utils.Utils.murmur2(k.getBytes(StandardCharsets.UTF_8))) % 2 == 0) {
                    assertEquals(4L, kp.findPublishedEvent(TOPIC, k, uId).orElseThrow().offset()); break; } } } }
    private static OutboxEvent ev(String t, String agg, UUID eid, String pk, int maxAtt, Instant ts) {
        return OutboxEvent.pending("invoicing", t, "INVOICE", agg, 1L, "drv-1", eid,
            "InvoiceStateChanged", TOPIC, pk, "{}", "{}", "corr", null, maxAtt, ts); } }
