package com.evpnc.invoicing.persistence;
import com.evpnc.invoicing.GibInvoiceIssuerPort;
import com.evpnc.invoicing.InvoiceSagaService;
import com.evpnc.invoicing.outbox.DeterministicEventId;
import com.evpnc.invoicing.outbox.OutboxEvent;
import com.evpnc.invoicing.outbox.OutboxRepository;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;
/** Persistence port for dual-event invoicing saga state, exact-once CDR dedupe, and invoice queries. */
public interface InvoicingRepository { String PRODUCER_INVOICING = "invoicing";
    String TOPIC_INVOICE_STATE_CHANGED = "ev.invoice.invoice-state-changed.v1";
    record CdrEventCommand(String tenantId, String paymentId, String cdrId, String driverRef,
        Long kwhMillis, String correlationId, String traceparent) { }
    record PaymentCapturedCommand(String tenantId, String paymentId, long totalMinor, String currency,
        String driverRef, Instant capturedAt, String correlationId, String traceparent) { }
    Optional<InvoiceSagaService.IssuedInvoice> recordCdrAndTryIssue(CdrEventCommand cmd, GibInvoiceIssuerPort issuer,
        OutboxRepository outbox, ObjectMapper mapper, String topic, int maxAtt);
    Optional<InvoiceSagaService.IssuedInvoice> recordCaptureAndTryIssue(PaymentCapturedCommand cmd,
        GibInvoiceIssuerPort issuer, OutboxRepository outbox, ObjectMapper mapper, String topic, int maxAtt);
    Optional<InvoiceSagaService.IssuedInvoice> findByPaymentId(String tenantId, String paymentId);
    List<InvoiceSagaService.IssuedInvoice> findInvoices(String t, String drv, String cdr, String pay);
    static void stageOutbox(OutboxRepository repo, ObjectMapper mapper, String tenantId,
            InvoiceSagaService.IssuedInvoice inv, String corr, String trace, String topic, int maxAtt) {
        if (repo == null) { return; }
        UUID eid = DeterministicEventId.forInvoiceStateChanged(tenantId, inv.paymentId(), inv.invoiceId(), "ISSUED");
        Map<String, Object> p = new LinkedHashMap<>();
        p.put("eventId", eid.toString()); p.put("eventType", "InvoiceStateChanged"); p.put("eventVersion", 1);
        p.put("occurredAt", inv.issuedAt().toString()); p.put("tenantId", tenantId);
        p.put("invoiceId", inv.invoiceId()); p.put("paymentId", inv.paymentId()); p.put("cdrId", inv.cdrId());
        p.put("driverRef", inv.driverRef()); p.put("state", "ISSUED"); p.put("totalMinor", inv.totalMinor());
        p.put("currency", inv.currency()); p.put("kwhMillis", inv.kwhMillis());
        p.put("issuedAt", inv.issuedAt().toString()); p.put("correlationId", corr);
        String rt = DeterministicEventId.resolveTraceparent(trace); Map<String, String> h = new LinkedHashMap<>();
        DeterministicEventId.applyCloudEventHeaders(
            h, eid, topic, inv.issuedAt(), inv.invoiceId(), rt, corr, tenantId, true); try {
            repo.insertIdempotent(OutboxEvent.pending(PRODUCER_INVOICING, tenantId, "INVOICE", inv.invoiceId(), 1L,
                inv.driverRef(), eid, "InvoiceStateChanged", topic,
                DeterministicEventId.partitionKey(tenantId, inv.paymentId()),
                mapper.writeValueAsString(p), mapper.writeValueAsString(h), corr, rt, maxAtt, inv.issuedAt()));
        } catch (JacksonException ex) { throw new IllegalStateException("Failed serializing outbox event", ex); } }
    static String firstNonBlank(String a, String b) {
        return (a != null && !a.isBlank()) ? a.trim() : ((b != null && !b.isBlank()) ? b.trim() : null); } }
