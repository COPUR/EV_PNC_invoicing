package com.evpnc.invoicing;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.regex.Pattern;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

/**
 * Invoicing saga (02-tech-stack 2.2 &amp; v0.2 fix):
 * Waits for BOTH ev.roaming.cdr-received.v1 AND ev.payment.payment-state-changed.v1 (CAPTURED)
 * keyed by (tenantId, paymentId), then issues via the V-01 GIB ACL port and emits
 * ev.invoice.invoice-state-changed.v1.
 */
@Service
public class InvoiceSagaService {

    private static final String DEFAULT_TENANT = "default";
    private static final String DEFAULT_CURRENCY = "TRY";
    private static final String OUTBOX_TOPIC = "ev.invoice.invoice-state-changed.v1";
    private static final Pattern ISO_CURRENCY = Pattern.compile("^[A-Z]{3}$");

    public record IssuedInvoice(
        String invoiceId,
        String paymentId,
        String cdrId,
        long totalMinor,
        String currency,
        Instant issuedAt
    ) {}

    public record InvoiceOutboxEvent(
        String topic,
        String paymentId,
        String invoiceId,
        String state,
        Instant occurredAt
    ) {}

    private record TenantPaymentKey(String tenantId, String paymentId) {}

    private record CaptureDetails(long totalMinor, String currency) {}

    private final GibInvoiceIssuerPort gibInvoiceIssuer;
    private final Map<TenantPaymentKey, String> cdrByPayment = new ConcurrentHashMap<>();
    private final Map<TenantPaymentKey, CaptureDetails> captureByPayment = new ConcurrentHashMap<>();
    private final Map<TenantPaymentKey, IssuedInvoice> issuedByPayment = new ConcurrentHashMap<>();
    private final Map<String, List<InvoiceOutboxEvent>> outboxByTenant = new ConcurrentHashMap<>();
    private final List<InvoiceOutboxEvent> allOutbox = new CopyOnWriteArrayList<>();

    public InvoiceSagaService() {
        this(new StubGibInvoiceIssuerAdapter());
    }

    @Autowired
    public InvoiceSagaService(GibInvoiceIssuerPort gibInvoiceIssuer) {
        this.gibInvoiceIssuer = Objects.requireNonNull(gibInvoiceIssuer, "gibInvoiceIssuer must not be null");
    }

    public Optional<IssuedInvoice> onCdrReceived(String paymentId, String cdrId) {
        return onCdrReceived(DEFAULT_TENANT, paymentId, cdrId);
    }

    public Optional<IssuedInvoice> onCdrReceived(String tenantId, String paymentId, String cdrId) {
        String validTenant = requireNonBlank(tenantId, "tenantId");
        String validPaymentId = requireNonBlank(paymentId, "paymentId");
        String validCdrId = requireNonBlank(cdrId, "cdrId");

        TenantPaymentKey key = new TenantPaymentKey(validTenant, validPaymentId);
        String existingCdr = cdrByPayment.putIfAbsent(key, validCdrId);
        if (existingCdr != null && !existingCdr.equals(validCdrId)) {
            throw new InvoiceConflictException("Conflicting cdrId received for paymentId: " + validPaymentId);
        }
        return tryIssue(key);
    }

    public Optional<IssuedInvoice> onPaymentCaptured(String paymentId, long totalMinor) {
        return onPaymentCaptured(DEFAULT_TENANT, paymentId, totalMinor, DEFAULT_CURRENCY);
    }

    public Optional<IssuedInvoice> onPaymentCaptured(
        String tenantId,
        String paymentId,
        long totalMinor,
        String currency
    ) {
        String validTenant = requireNonBlank(tenantId, "tenantId");
        String validPaymentId = requireNonBlank(paymentId, "paymentId");
        if (totalMinor <= 0L) {
            throw new IllegalArgumentException("totalMinor must be positive");
        }
        String validCurrency = requireCurrency(currency);

        TenantPaymentKey key = new TenantPaymentKey(validTenant, validPaymentId);
        CaptureDetails incoming = new CaptureDetails(totalMinor, validCurrency);
        CaptureDetails existing = captureByPayment.putIfAbsent(key, incoming);
        if (existing != null && !existing.equals(incoming)) {
            throw new InvoiceConflictException(
                "Conflicting payment capture payload received for paymentId: " + validPaymentId
            );
        }
        return tryIssue(key);
    }

    public IssuedInvoice getIssuedInvoice(String tenantId, String paymentId) {
        String validTenant = requireNonBlank(tenantId, "tenantId");
        String validPaymentId = requireNonBlank(paymentId, "paymentId");
        IssuedInvoice issued = issuedByPayment.get(new TenantPaymentKey(validTenant, validPaymentId));
        if (issued == null) {
            throw new InvoiceNotFoundException(validPaymentId);
        }
        return issued;
    }

    public List<InvoiceOutboxEvent> outboxSnapshot() {
        return List.copyOf(allOutbox);
    }

    public List<InvoiceOutboxEvent> outboxSnapshot(String tenantId) {
        String validTenant = requireNonBlank(tenantId, "tenantId");
        List<InvoiceOutboxEvent> events = outboxByTenant.get(validTenant);
        return events == null ? List.of() : List.copyOf(events);
    }

    private Optional<IssuedInvoice> tryIssue(TenantPaymentKey key) {
        String cdrId = cdrByPayment.get(key);
        CaptureDetails capture = captureByPayment.get(key);
        if (cdrId == null || capture == null) {
            return Optional.empty();
        }
        IssuedInvoice issued = issuedByPayment.computeIfAbsent(key, k -> {
            String invoiceRef = gibInvoiceIssuer.issueInvoiceReference(
                new GibInvoiceIssuerPort.GibIssueCommand(
                    k.tenantId(),
                    k.paymentId(),
                    cdrId,
                    capture.totalMinor(),
                    capture.currency()
                )
            );
            Instant now = Instant.now();
            IssuedInvoice created = new IssuedInvoice(
                invoiceRef,
                k.paymentId(),
                cdrId,
                capture.totalMinor(),
                capture.currency(),
                now
            );
            InvoiceOutboxEvent event = new InvoiceOutboxEvent(
                OUTBOX_TOPIC,
                k.paymentId(),
                created.invoiceId(),
                "ISSUED",
                created.issuedAt()
            );
            outboxByTenant
                .computeIfAbsent(k.tenantId(), ignored -> new CopyOnWriteArrayList<>())
                .add(event);
            allOutbox.add(event);
            return created;
        });
        return Optional.of(issued);
    }

    private static String requireNonBlank(String value, String fieldName) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(fieldName + " must not be blank");
        }
        return value;
    }

    private static String requireCurrency(String currency) {
        if (currency == null || !ISO_CURRENCY.matcher(currency).matches()) {
            throw new IllegalArgumentException("currency must be a 3-letter uppercase ISO code");
        }
        return currency;
    }
}
