package com.evpnc.invoicing.api;

import com.evpnc.invoicing.InvoiceSagaService;
import jakarta.validation.Valid;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.regex.Pattern;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Thin REST controller implementing openapi/invoicing-v1.yaml over InvoiceSagaService.
 */
@RestController
@RequestMapping("/v1/invoices")
public class InvoiceController {

    static final Pattern TENANT_PATTERN = Pattern.compile("^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$");
    static final Pattern EXTERNAL_REF_PATTERN = Pattern.compile("^[a-zA-Z0-9._-]{1,64}$");
    static final Pattern DRIVER_REF_PATTERN = Pattern.compile("^[a-zA-Z0-9._:-]{1,128}$");
    private static final Pattern REQUEST_ID_PATTERN = Pattern.compile("^[a-zA-Z0-9._:-]{1,128}$");
    private static final Pattern TRACEPARENT_PATTERN = Pattern.compile(
        "^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$"
    );

    private final InvoiceSagaService invoiceSagaService;

    public InvoiceController(InvoiceSagaService invoiceSagaService) {
        this.invoiceSagaService = Objects.requireNonNull(invoiceSagaService, "invoiceSagaService must not be null");
    }

    @GetMapping(produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<List<InvoiceDtos.InvoiceResponse>> listInvoices(
            @RequestHeader("X-Tenant-Id") String tenantId,
            @RequestHeader(value = "X-Request-ID", required = false) String requestId,
            @RequestHeader(value = "traceparent", required = false) String traceparent,
            @RequestParam(value = "driverRef", required = false) String driverRef,
            @RequestParam(value = "cdrId", required = false) String cdrId,
            @RequestParam(value = "paymentId", required = false) String paymentId) {
        String validTenant = requireTenant(tenantId);
        HttpHeaders headers = buildCorrelationHeaders(requestId, traceparent);
        List<InvoiceDtos.InvoiceResponse> list = invoiceSagaService.listIssuedInvoices(
                validTenant, optPat(driverRef, DRIVER_REF_PATTERN, "driverRef"),
                optPat(cdrId, EXTERNAL_REF_PATTERN, "cdrId"), optPat(paymentId, EXTERNAL_REF_PATTERN, "paymentId"))
            .stream().map(InvoiceDtos.InvoiceResponse::from).toList();
        return ResponseEntity.ok().headers(headers).body(list);
    }

    @GetMapping(path = "/{paymentId}", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<InvoiceDtos.InvoiceResponse> getInvoiceByPaymentId(
        @PathVariable("paymentId") String paymentId,
        @RequestHeader("X-Tenant-Id") String tenantId,
        @RequestHeader(value = "X-Request-ID", required = false) String requestId,
        @RequestHeader(value = "traceparent", required = false) String traceparent
    ) {
        String validTenant = requireTenant(tenantId);
        String validPaymentId = requirePattern(paymentId, EXTERNAL_REF_PATTERN, "paymentId");
        HttpHeaders headers = buildCorrelationHeaders(requestId, traceparent);

        InvoiceSagaService.IssuedInvoice issued = invoiceSagaService.getIssuedInvoice(validTenant, validPaymentId);
        return ResponseEntity.ok()
            .headers(headers)
            .body(InvoiceDtos.InvoiceResponse.from(issued));
    }

    @PostMapping(
        path = "/events/cdr",
        consumes = MediaType.APPLICATION_JSON_VALUE,
        produces = MediaType.APPLICATION_JSON_VALUE
    )
    public ResponseEntity<InvoiceDtos.SagaTransitionResponse> ingestCdrReceived(
        @RequestHeader("X-Tenant-Id") String tenantId,
        @RequestHeader(value = "X-Request-ID", required = false) String requestId,
        @RequestHeader(value = "traceparent", required = false) String traceparent,
        @Valid @RequestBody InvoiceDtos.CdrReceivedRequest body
    ) {
        String validTenant = requireTenant(tenantId);
        HttpHeaders headers = buildCorrelationHeaders(requestId, traceparent);
        boolean noExtras = body.driverRef() == null && body.kwhMillis() == null
            && (requestId == null || requestId.isBlank()) && (traceparent == null || traceparent.isBlank());
        Optional<InvoiceSagaService.IssuedInvoice> issued = noExtras
            ? invoiceSagaService.onCdrReceived(validTenant, body.paymentId(), body.cdrId())
            : invoiceSagaService.onCdrReceived(validTenant, body.paymentId(), body.cdrId(), body.driverRef(),
                body.kwhMillis(), headers.getFirst("X-Request-ID"), headers.getFirst("traceparent"));
        return transitionResponse(body.paymentId(), issued, InvoiceDtos.SagaStatus.PENDING_PAYMENT_CAPTURE, headers);
    }

    @PostMapping(
        path = "/events/payment-captured",
        consumes = MediaType.APPLICATION_JSON_VALUE,
        produces = MediaType.APPLICATION_JSON_VALUE
    )
    public ResponseEntity<InvoiceDtos.SagaTransitionResponse> ingestPaymentCaptured(
        @RequestHeader("X-Tenant-Id") String tenantId,
        @RequestHeader(value = "X-Request-ID", required = false) String requestId,
        @RequestHeader(value = "traceparent", required = false) String traceparent,
        @Valid @RequestBody InvoiceDtos.PaymentCapturedRequest body
    ) {
        String validTenant = requireTenant(tenantId);
        HttpHeaders headers = buildCorrelationHeaders(requestId, traceparent);
        boolean noExtras = body.driverRef() == null && body.capturedAt() == null
            && (requestId == null || requestId.isBlank()) && (traceparent == null || traceparent.isBlank());
        Optional<InvoiceSagaService.IssuedInvoice> issued = noExtras
            ? invoiceSagaService.onPaymentCaptured(validTenant, body.paymentId(), body.totalMinor(), body.currency())
            : invoiceSagaService.onPaymentCaptured(validTenant, body.paymentId(), body.totalMinor(),
                body.currency(), body.driverRef(), body.capturedAt(),
                headers.getFirst("X-Request-ID"), headers.getFirst("traceparent"));
        return transitionResponse(body.paymentId(), issued, InvoiceDtos.SagaStatus.PENDING_CDR, headers);
    }

    @GetMapping(path = "/outbox", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<InvoiceDtos.OutboxSnapshotResponse> listOutboxEvents(
        @RequestHeader("X-Tenant-Id") String tenantId,
        @RequestHeader(value = "X-Request-ID", required = false) String requestId,
        @RequestHeader(value = "traceparent", required = false) String traceparent
    ) {
        String validTenant = requireTenant(tenantId);
        HttpHeaders headers = buildCorrelationHeaders(requestId, traceparent);

        List<InvoiceDtos.InvoiceOutboxEventView> events = invoiceSagaService.outboxSnapshot(validTenant).stream()
            .map(InvoiceDtos.InvoiceOutboxEventView::from)
            .toList();
        return ResponseEntity.ok()
            .headers(headers)
            .body(new InvoiceDtos.OutboxSnapshotResponse(validTenant, events));
    }

    private static ResponseEntity<InvoiceDtos.SagaTransitionResponse> transitionResponse(
        String paymentId,
        Optional<InvoiceSagaService.IssuedInvoice> issued,
        InvoiceDtos.SagaStatus pendingStatus,
        HttpHeaders headers
    ) {
        if (issued.isPresent()) {
            InvoiceDtos.InvoiceResponse response = InvoiceDtos.InvoiceResponse.from(issued.get());
            return ResponseEntity.ok()
                .headers(headers)
                .body(new InvoiceDtos.SagaTransitionResponse(
                    paymentId,
                    InvoiceDtos.SagaStatus.ISSUED,
                    response
                ));
        }
        return ResponseEntity.status(HttpStatus.ACCEPTED)
            .headers(headers)
            .body(new InvoiceDtos.SagaTransitionResponse(paymentId, pendingStatus, null));
    }

    static HttpHeaders buildCorrelationHeaders(String requestId, String traceparent) {
        HttpHeaders headers = new HttpHeaders();
        String resolvedRequestId = (requestId == null || requestId.isBlank())
            ? UUID.randomUUID().toString()
            : requirePattern(requestId, REQUEST_ID_PATTERN, "X-Request-ID");
        headers.set("X-Request-ID", resolvedRequestId);

        if (traceparent != null && !traceparent.isBlank()) {
            headers.set("traceparent", requirePattern(traceparent, TRACEPARENT_PATTERN, "traceparent"));
        }
        return headers;
    }

    static String requireTenant(String tenantId) {
        return requirePattern(tenantId, TENANT_PATTERN, "X-Tenant-Id").trim().toLowerCase(Locale.ROOT);
    }

    static String requirePattern(String value, Pattern pattern, String name) {
        if (value == null || !pattern.matcher(value).matches()) {
            throw new IllegalArgumentException(name + " has invalid format");
        }
        return value;
    }

    private static String optPat(String v, Pattern p, String name) {
        return (v == null || v.isBlank()) ? null : requirePattern(v.trim(), p, name);
    }
}
