package com.evpnc.invoicing.api;

import com.evpnc.invoicing.InvoiceSagaService;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import java.time.Instant;
import java.util.List;

/**
 * Request and response DTOs aligned with openapi/invoicing-v1.yaml (zero PII).
 */
public final class InvoiceDtos {

    private static final String EXTERNAL_REF_REGEX = "^[a-zA-Z0-9._-]{1,64}$";
    private static final String DRIVER_REF_REGEX = "^[a-zA-Z0-9._:-]{1,128}$";
    private static final String CURRENCY_REGEX = "^[A-Z]{3}$";

    private InvoiceDtos() {}

    public record CdrReceivedRequest(
        @NotBlank(message = "paymentId must not be blank")
        @Pattern(regexp = EXTERNAL_REF_REGEX, message = "paymentId contains invalid characters")
        String paymentId,
        @NotBlank(message = "cdrId must not be blank")
        @Pattern(regexp = EXTERNAL_REF_REGEX, message = "cdrId contains invalid characters")
        String cdrId,
        @Pattern(regexp = DRIVER_REF_REGEX, message = "driverRef contains invalid characters") String driverRef,
        @Min(value = 0L, message = "kwhMillis must not be negative") Long kwhMillis
    ) {
        public CdrReceivedRequest(String paymentId, String cdrId) { this(paymentId, cdrId, null, null); }
    }

    public record PaymentCapturedRequest(
        @NotBlank(message = "paymentId must not be blank")
        @Pattern(regexp = EXTERNAL_REF_REGEX, message = "paymentId contains invalid characters")
        String paymentId,
        @NotNull(message = "totalMinor is required")
        @Min(value = 1L, message = "totalMinor must be positive")
        Long totalMinor,
        @NotBlank(message = "currency must not be blank")
        @Pattern(regexp = CURRENCY_REGEX, message = "currency must be a 3-letter ISO code")
        String currency,
        @Pattern(regexp = DRIVER_REF_REGEX, message = "driverRef contains invalid characters") String driverRef,
        Instant capturedAt
    ) {
        public PaymentCapturedRequest(String p, Long m, String c) { this(p, m, c, null, null); }
    }

    public record InvoiceResponse(
        String invoiceId,
        String paymentId,
        String cdrId,
        long totalMinor,
        String currency,
        String state,
        Instant issuedAt, String driverRef, Long kwhMillis
    ) {
        public InvoiceResponse(String i, String p, String c, long m, String cur, String st, Instant at) {
            this(i, p, c, m, cur, st, at, null, null);
        }
        public static InvoiceResponse from(InvoiceSagaService.IssuedInvoice issued) {
            return new InvoiceResponse(
                issued.invoiceId(),
                issued.paymentId(),
                issued.cdrId(),
                issued.totalMinor(),
                issued.currency(),
                "ISSUED",
                issued.issuedAt(), issued.driverRef(), issued.kwhMillis()
            );
        }
    }

    public enum SagaStatus {
        PENDING_PAYMENT_CAPTURE,
        PENDING_CDR,
        ISSUED
    }

    public record SagaTransitionResponse(
        String paymentId,
        SagaStatus status,
        InvoiceResponse invoice
    ) {}

    public record InvoiceOutboxEventView(
        String topic,
        String paymentId,
        String invoiceId,
        String state,
        Instant occurredAt
    ) {
        public static InvoiceOutboxEventView from(InvoiceSagaService.InvoiceOutboxEvent event) {
            return new InvoiceOutboxEventView(
                event.topic(),
                event.paymentId(),
                event.invoiceId(),
                event.state(),
                event.occurredAt()
            );
        }
    }

    public record OutboxSnapshotResponse(
        String tenantId,
        List<InvoiceOutboxEventView> events
    ) {}

    /** Statutory AFIR guest receipt response with VAT breakdown and zero PII. */
    public record GuestReceiptResponse(
        String receiptId,
        String invoiceId,
        String paymentId,
        String cdrId,
        long totalMinor,
        long netMinor,
        long vatMinor,
        int vatRateBps,
        String currency,
        String state,
        String receiptMode,
        String legalBasis,
        boolean accountRequired,
        boolean vatIncluded,
        Instant issuedAt,
        Long kwhMillis
    ) {
        public static GuestReceiptResponse from(InvoiceSagaService.GuestReceipt receipt) {
            return new GuestReceiptResponse(
                receipt.receiptId(),
                receipt.invoiceId(),
                receipt.paymentId(),
                receipt.cdrId(),
                receipt.totalMinor(),
                receipt.netMinor(),
                receipt.vatMinor(),
                receipt.vatRateBps(),
                receipt.currency(),
                receipt.state(),
                receipt.receiptMode(),
                receipt.legalBasis(),
                receipt.accountRequired(),
                receipt.vatIncluded(),
                receipt.issuedAt(),
                receipt.kwhMillis()
            );
        }
    }
}
