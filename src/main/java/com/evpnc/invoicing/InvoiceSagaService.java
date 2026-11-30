package com.evpnc.invoicing;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import org.springframework.stereotype.Service;

/**
 * Invoicing saga (02-tech-stack §2.2 & v0.2 fix):
 * Waits for BOTH ev.roaming.cdr-received.v1 AND ev.payment.payment-state-changed.v1 (CAPTURED)
 * keyed by paymentId, then issues a GIB e-Arsiv/e-Fatura invoice and emits ev.invoice.invoice-state-changed.v1.
 */
@Service
public class InvoiceSagaService {
    public record IssuedInvoice(String invoiceId, String paymentId, String cdrId, long totalMinor, String currency, Instant issuedAt) {}
    public record InvoiceOutboxEvent(String topic, String paymentId, String invoiceId, String state, Instant occurredAt) {}

    private final Map<String, String> cdrByPayment = new ConcurrentHashMap<>();
    private final Map<String, Long> capturedAmountByPayment = new ConcurrentHashMap<>();
    private final Map<String, IssuedInvoice> issuedByPayment = new ConcurrentHashMap<>();
    private final List<InvoiceOutboxEvent> outbox = new CopyOnWriteArrayList<>();

    public Optional<IssuedInvoice> onCdrReceived(String paymentId, String cdrId) {
        cdrByPayment.putIfAbsent(paymentId, cdrId);
        return tryIssue(paymentId);
    }

    public Optional<IssuedInvoice> onPaymentCaptured(String paymentId, long totalMinor) {
        capturedAmountByPayment.putIfAbsent(paymentId, totalMinor);
        return tryIssue(paymentId);
    }

    private Optional<IssuedInvoice> tryIssue(String paymentId) {
        String cdrId = cdrByPayment.get(paymentId);
        Long amount = capturedAmountByPayment.get(paymentId);
        if (cdrId == null || amount == null) {
            return Optional.empty();
        }
        IssuedInvoice inv = issuedByPayment.computeIfAbsent(paymentId, pid -> {
            IssuedInvoice created = new IssuedInvoice("GIB-" + pid, pid, cdrId, amount, "TRY", Instant.now());
            outbox.add(new InvoiceOutboxEvent("ev.invoice.invoice-state-changed.v1", pid, created.invoiceId(), "ISSUED", created.issuedAt()));
            return created;
        });
        return Optional.of(inv);
    }

    public List<InvoiceOutboxEvent> outboxSnapshot() {
        return List.copyOf(outbox);
    }
}
