package com.evpnc.invoicing.api;
import com.evpnc.invoicing.outbox.OutboxEvent;
import com.evpnc.invoicing.outbox.OutboxRelayService;
import com.evpnc.invoicing.outbox.OutboxStatus;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
/** Tenant-isolated operator API for inspecting the invoicing outbox and controlling its Kafka relay. */
@RestController @RequestMapping("/v1/invoices/outbox")
public class InvoiceOutboxController { private final OutboxRelayService relay;
    public InvoiceOutboxController(OutboxRelayService relay) { this.relay = Objects.requireNonNull(relay); }
    @GetMapping(path = "/events", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<List<OutboxEvent>> listEvents(@RequestHeader("X-Tenant-Id") String t,
            @RequestHeader HttpHeaders h, @RequestParam(required = false) String topic,
            @RequestParam(required = false) String status, @RequestParam(required = false) String aggregateId,
            @RequestParam(required = false) String driverRef, @RequestParam(defaultValue = "50") int limit) {
        String vt = reqT(t); if (limit < 1) { throw new IllegalArgumentException("limit must be >= 1"); }
        List<OutboxStatus> st = (status == null || status.isBlank()) ? List.of()
            : Arrays.stream(status.split(",")).filter(s -> !s.isBlank()).map(OutboxStatus::parseFilterStatus).toList();
        return ok(h, relay.findEvents(vt, topic, st, aggregateId, driverRef, limit)); }
    @GetMapping(path = "/status", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<OutboxRelayService.OutboxRelayStatusView> getStatus(@RequestHeader("X-Tenant-Id") String t,
            @RequestHeader HttpHeaders h, @RequestParam(required = false) String driverRef,
            @RequestParam(required = false) String aggregateId) {
        return ok(h, relay.getStatus(reqT(t), aggregateId, driverRef)); }
    @PostMapping(path = "/relay/pause", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<OutboxRelayService.OutboxRelayStatusView> pause(
            @RequestHeader("X-Tenant-Id") String t, @RequestHeader HttpHeaders h) {
        return ok(h, relay.pause(reqT(t))); }
    @PostMapping(path = "/relay/resume", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<OutboxRelayService.OutboxRelayStatusView> resume(
            @RequestHeader("X-Tenant-Id") String t, @RequestHeader HttpHeaders h) {
        return ok(h, relay.resume(reqT(t))); }
    @PostMapping(path = {"/relay/flush", "/relay/run-once"}, produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<OutboxRelayService.FlushResult> flush(@RequestHeader("X-Tenant-Id") String t,
            @RequestHeader HttpHeaders h, @RequestBody(required = false) FlushRequest req) {
        String vt = reqT(t); Integer max = req != null ? req.maxEvents() : null;
        if (max != null && max < 1) { throw new IllegalArgumentException("maxEvents must be >= 1"); }
        return ok(h, relay.flush(vt, max)); }
    @PostMapping(path = "/relay/restart", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<OutboxRelayService.RestartResult> restart(@RequestHeader("X-Tenant-Id") String t,
            @RequestHeader HttpHeaders h, @RequestBody(required = false) RestartRequest req) {
        return ok(h, relay.restart(reqT(t), req == null || req.flushImmediately() == null || req.flushImmediately()));
    } private static <T> ResponseEntity<T> ok(HttpHeaders h, T body) {
        return ResponseEntity.ok().headers(InvoiceController.buildCorrelationHeaders(
            h.getFirst("X-Request-ID"), h.getFirst("traceparent"))).body(body); }
    private static String reqT(String t) { return InvoiceController.requireTenant(t); }
    public record FlushRequest(Integer maxEvents) { } public record RestartRequest(Boolean flushImmediately) { } }
