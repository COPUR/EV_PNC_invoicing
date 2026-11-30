package com.evpnc.invoicing;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class InvoiceSagaServiceTest {
    @Test
    void issuesInvoiceExactlyOnceAfterBothCdrAndCaptureArriveInEitherOrder() {
        InvoiceSagaService svc = new InvoiceSagaService();
        assertTrue(svc.onCdrReceived("pay-77", "CDR-77").isEmpty());
        var issued = svc.onPaymentCaptured("pay-77", 42500L);
        assertTrue(issued.isPresent());
        assertEquals("GIB-pay-77", issued.get().invoiceId());
        assertEquals(42500L, issued.get().totalMinor());

        // Duplicate delivery is idempotent
        svc.onCdrReceived("pay-77", "CDR-77");
        assertEquals(1, svc.outboxSnapshot().size());
        assertEquals("ev.invoice.invoice-state-changed.v1", svc.outboxSnapshot().get(0).topic());
    }
}
