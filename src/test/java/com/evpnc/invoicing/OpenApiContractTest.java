package com.evpnc.invoicing;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;

class OpenApiContractTest {

    @Test
    void openApi31ContractContainsRequiredEndpointsHeadersAndZeroPii() throws IOException {
        Path contractPath = Path.of("openapi/invoicing-v1.yaml");
        assertTrue(Files.exists(contractPath), "openapi/invoicing-v1.yaml must exist");
        String spec = Files.readString(contractPath);

        assertTrue(spec.contains("openapi: 3.1.0"));
        assertTrue(spec.contains("/v1/invoices/{paymentId}:"));
        assertTrue(spec.contains("/v1/guest/receipts/{paymentId}:"));
        assertTrue(spec.contains("getGuestReceiptByPaymentId"));
        assertTrue(spec.contains("GuestReceiptResponse:"));
        assertTrue(spec.contains("netMinor:"));
        assertTrue(spec.contains("vatMinor:"));
        assertTrue(spec.contains("vatRateBps:"));
        assertTrue(spec.contains("receiptMode:"));
        assertTrue(spec.contains("legalBasis:"));
        assertTrue(spec.contains("accountRequired:"));
        assertTrue(spec.contains("/v1/invoices/events/cdr:"));
        assertTrue(spec.contains("/v1/invoices/events/payment-captured:"));
        assertTrue(spec.contains("totalMinor:"));
        assertTrue(spec.contains("currency:"));
        assertTrue(spec.contains("X-Tenant-Id"));
        assertTrue(spec.contains("X-Request-ID"));
        assertTrue(spec.contains("traceparent"));
        assertTrue(spec.contains("application/problem+json"));
        assertTrue(spec.contains("ProblemDetails:"));

        String lower = spec.toLowerCase();
        assertFalse(lower.contains("licenseplate"));
        assertFalse(lower.contains("taxnumber"));
        assertFalse(lower.contains("email:"));
        assertFalse(lower.contains("phone:"));
    }
}
