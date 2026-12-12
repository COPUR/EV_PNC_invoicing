package com.evpnc.invoicing.api;

import com.evpnc.invoicing.InvoiceSagaService;
import java.util.Objects;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Serves statutory AFIR ad-hoc guest charging receipts scoped by tenant and paymentId (zero PII).
 */
@RestController
@RequestMapping({"/v1/guest/receipts", "/api/v1/guest/receipts"})
public class GuestReceiptController {

    private final InvoiceSagaService invoiceSagaService;

    public GuestReceiptController(InvoiceSagaService invoiceSagaService) {
        this.invoiceSagaService = Objects.requireNonNull(invoiceSagaService, "invoiceSagaService must not be null");
    }

    @GetMapping(path = "/{paymentId}", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<InvoiceDtos.GuestReceiptResponse> getGuestReceiptByPaymentId(
        @PathVariable("paymentId") String paymentId,
        @RequestHeader("X-Tenant-Id") String tenantId,
        @RequestHeader(value = "X-Request-ID", required = false) String requestId,
        @RequestHeader(value = "traceparent", required = false) String traceparent
    ) {
        String validTenant = InvoiceController.requireTenant(tenantId);
        String validPaymentId = InvoiceController.requirePattern(
            paymentId, InvoiceController.EXTERNAL_REF_PATTERN, "paymentId");
        HttpHeaders headers = InvoiceController.buildCorrelationHeaders(requestId, traceparent);

        InvoiceSagaService.GuestReceipt receipt = invoiceSagaService.getGuestReceipt(validTenant, validPaymentId);
        return ResponseEntity.ok()
            .headers(headers)
            .body(InvoiceDtos.GuestReceiptResponse.from(receipt));
    }
}
