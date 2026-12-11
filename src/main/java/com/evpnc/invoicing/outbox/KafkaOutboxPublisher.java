package com.evpnc.invoicing.outbox;
import jakarta.annotation.PreDestroy;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.DisconnectException;
import org.apache.kafka.common.errors.InvalidProducerEpochException;
import org.apache.kafka.common.errors.NetworkException;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.utils.Utils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
/** Kafka {@link OutboxPublisher} with idempotent producer ({@code acks=all}) and {@code read_committed} tail scan. */
public class KafkaOutboxPublisher implements OutboxPublisher, AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(KafkaOutboxPublisher.class);
    private final ObjectMapper mapper; private final String bs; private final String cid;
    private final int mb; private final int rt; private final int dt; private final int st; private final long tailLim;
    private final Supplier<Producer<String, String>> pf; private final Supplier<Consumer<String, String>> cf;
    private final Object lock = new Object(); private volatile Producer<String, String> prod;
    public KafkaOutboxPublisher(ObjectMapper om, String bs, String cid, int mb, int rt, int dt, int st, long lim) {
        this(om, bs, cid, mb, rt, dt, st, lim, null, null); }
    public KafkaOutboxPublisher(ObjectMapper om, String bs, String cid, int mb, int rt, int dt, int st, long lim,
            Supplier<Producer<String, String>> pf, Supplier<Consumer<String, String>> cf) {
        this.mapper = Objects.requireNonNull(om); this.bs = bs == null ? "" : bs.trim();
        this.cid = (cid == null || cid.isBlank()) ? "con-invoicing-outbox" : cid.trim();
        this.mb = Math.max(100, mb); this.rt = Math.max(100, rt); this.dt = Math.max(this.rt, dt);
        this.st = Math.max(100, st); this.tailLim = Math.max(1L, lim);
        this.pf = pf != null ? pf : () -> new KafkaProducer<>(buildProducerProperties());
        this.cf = cf != null ? cf : () -> new KafkaConsumer<>(buildConsumerProperties()); }
    @Override public PublishReceipt publish(OutboxEvent ev) {
        Objects.requireNonNull(ev);
        if (bs.isBlank()) { throw new OutboxPublishException("CON_KAFKA_BOOTSTRAP_SERVERS not set", true); }
        var rec = new ProducerRecord<>(ev.topic(), null, ev.partitionKey(), ev.payloadJson(), headers(ev)); try {
            RecordMetadata md = getProd().send(rec).get(Math.max(250L, dt + 300L), TimeUnit.MILLISECONDS);
            return new PublishReceipt(md.partition(), md.offset()); } catch (InterruptedException ex) {
            Thread.currentThread().interrupt(); throw new OutboxPublishException("Interrupted", ex, true);
        } catch (TimeoutException | ExecutionException | KafkaException ex) {
            Throwable c = ex instanceof ExecutionException && ex.getCause() != null ? ex.getCause() : ex;
            for (Throwable t = c; t != null; t = t.getCause()) {
                if (t instanceof ProducerFencedException || t instanceof InvalidProducerEpochException) {
                    resetSession(); break; } } throw new OutboxPublishException(
                "Kafka publish failed: " + c.getMessage(), c, isRetriableKafkaThrowable(c)); } }
    @Override public Optional<PublishReceipt> findPublishedEvent(String tp, String key, UUID eid) {
        Objects.requireNonNull(tp); Objects.requireNonNull(eid); if (bs.isBlank()) { return Optional.empty(); }
        String exp = eid.toString(); Duration to = Duration.ofMillis(rt);
        try (Consumer<String, String> c = cf.get()) { List<PartitionInfo> rawPs = c.partitionsFor(tp, to);
            if (rawPs == null || rawPs.isEmpty()) { return Optional.empty(); }
            List<PartitionInfo> ps = new ArrayList<>(rawPs);
            ps.sort(Comparator.comparingInt(PartitionInfo::partition));
            byte[] kb = (key == null ? "" : key).getBytes(StandardCharsets.UTF_8);
            int idx = kb.length == 0 ? 0 : Utils.toPositive(Utils.murmur2(kb)) % ps.size();
            TopicPartition tpart = new TopicPartition(tp, ps.get(idx).partition()); c.assign(List.of(tpart));
            long beg = c.beginningOffsets(List.of(tpart), to).getOrDefault(tpart, 0L);
            long end = c.endOffsets(List.of(tpart), to).getOrDefault(tpart, 0L);
            if (end <= beg) { return Optional.empty(); } c.seek(tpart, Math.max(beg, end - tailLim));
            long dl = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(Math.max(500L, dt));
            for (int empty = 0; System.nanoTime() < dl; ) { var recs = c.poll(Duration.ofMillis(100));
                for (var r : recs.records(tpart)) {
                    if (matches(r, exp)) { return Optional.of(new PublishReceipt(r.partition(), r.offset())); } }
                if (c.position(tpart) >= end || (recs.isEmpty() && ++empty >= 3)) { break; }
                if (!recs.isEmpty()) { empty = 0; } } return Optional.empty(); } catch (KafkaException ex) {
            if (isRetriableKafkaThrowable(ex)) {
                throw new OutboxPublishException("Kafka tail check failed: " + ex.getMessage(), ex, true); }
            LOG.warn("Non-retriable tail check error topic={}: {}", tp, ex.getMessage()); return Optional.empty(); } }
    @Override public void resetSession() {
        synchronized (lock) { Producer<String, String> a = this.prod; this.prod = null; if (a != null) {
                try { a.close(Duration.ofSeconds(2)); }
                catch (RuntimeException ex) { LOG.warn("Failed closing KafkaProducer: {}", ex.getMessage()); } } } }
    @PreDestroy @Override public void close() { resetSession(); }
    Properties buildProducerProperties() {
        return props(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bs, ProducerConfig.CLIENT_ID_CONFIG, cid,
            ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName(),
            ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName(),
            ProducerConfig.ACKS_CONFIG, "all", ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true,
            ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE, ProducerConfig.LINGER_MS_CONFIG, 0,
            ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5, ProducerConfig.MAX_BLOCK_MS_CONFIG, mb,
            ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, rt, ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, dt,
            ProducerConfig.RETRY_BACKOFF_MS_CONFIG, 100, ProducerConfig.RETRY_BACKOFF_MAX_MS_CONFIG, 500,
            ProducerConfig.RECONNECT_BACKOFF_MS_CONFIG, 100, ProducerConfig.RECONNECT_BACKOFF_MAX_MS_CONFIG, 1000); }
    Properties buildConsumerProperties() { return props(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bs,
            ConsumerConfig.CLIENT_ID_CONFIG, cid + "-tail-check",
            ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName(),
            ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName(),
            ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false, ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed",
            ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, rt,
            ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, Math.max(rt, dt));
    } private Properties props(Object... kv) {
        Properties p = new Properties(); p.put("socket.connection.setup.timeout.ms", st);
        p.put("socket.connection.setup.timeout.max.ms", Math.max(st, mb));
        for (int i = 0; i + 1 < kv.length; i += 2) { p.put(kv[i], kv[i + 1]); } return p; }
    private Producer<String, String> getProd() {
        Producer<String, String> ex = this.prod; if (ex != null) { return ex; }
        synchronized (lock) { if (this.prod == null) { this.prod = pf.get(); } return this.prod; } }
    private List<Header> headers(OutboxEvent ev) { Map<String, String> map = new LinkedHashMap<>();
        if (ev.headersJson() != null && !ev.headersJson().isBlank()) { try {
                JsonNode n = mapper.readTree(ev.headersJson()); if (n != null && n.isObject()) {
                    for (var e : n.properties()) { if (e.getValue() != null && !e.getValue().isNull()) {
                            map.put(e.getKey(), e.getValue().asString()); } } }
            } catch (JacksonException ex) { LOG.debug("Ignoring headers_json: {}", ex.getMessage()); } }
        DeterministicEventId.applyCloudEventHeaders(map, ev.eventId(), ev.topic(), ev.createdAt(), ev.aggregateId(),
            DeterministicEventId.resolveTraceparent(ev.traceparent()), ev.correlationId(), ev.tenantId(), false);
        map.put("outbox_sequence_no", Long.toString(ev.sequenceNo())); List<Header> out = new ArrayList<>(map.size());
        map.forEach((k, v) -> out.add(new RecordHeader(k, v.getBytes(StandardCharsets.UTF_8)))); return out; }
    private boolean matches(ConsumerRecord<String, String> r, String exp) {
        Header h = r.headers().lastHeader("ce_id"); if (h == null) { h = r.headers().lastHeader("event_id"); }
        if (h != null && h.value() != null
                && exp.equalsIgnoreCase(new String(h.value(), StandardCharsets.UTF_8).trim())) { return true; }
        if (r.value() != null && !r.value().isBlank()) { try { JsonNode t = mapper.readTree(r.value());
                String id = t != null ? t.path("eventId").asString(null) : null;
                return id != null && exp.equalsIgnoreCase(id);
            } catch (JacksonException ex) { LOG.debug("Ignoring non-JSON tail payload: {}", ex.getMessage()); } }
        return false; } static boolean isRetriableKafkaThrowable(Throwable t) {
        for (Throwable c = t; c != null; c = c.getCause()) {
            if (c instanceof RetriableException || c instanceof org.apache.kafka.common.errors.TimeoutException
                    || c instanceof TimeoutException || c instanceof NetworkException
                    || c instanceof DisconnectException
                    || (c instanceof OutboxPublishException ope && ope.isBrokerRetriable())) { return true; } }
        return false; } }
