package com.evpnc.invoicing;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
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
        assertEquals("TRY", issued.get().currency());

        // Duplicate delivery is idempotent
        svc.onCdrReceived("pay-77", "CDR-77");
        svc.onPaymentCaptured("pay-77", 42500L);
        assertEquals(1, svc.outboxSnapshot().size());
        assertEquals("ev.invoice.invoice-state-changed.v1", svc.outboxSnapshot().get(0).topic());
    }

    @Test
    void issuesInvoiceWhenPaymentCaptureArrivesBeforeCdr() {
        InvoiceSagaService svc = new InvoiceSagaService();
        assertTrue(svc.onPaymentCaptured("tenant-a", "pay-88", 15000L, "EUR").isEmpty());

        var issued = svc.onCdrReceived("tenant-a", "pay-88", "CDR-88");
        assertTrue(issued.isPresent());
        assertEquals("GIB-pay-88", issued.get().invoiceId());
        assertEquals(15000L, issued.get().totalMinor());
        assertEquals("EUR", issued.get().currency());
        assertEquals(issued.get(), svc.getIssuedInvoice("tenant-a", "pay-88"));
    }

    @Test
    void isolatesTenantsAndThrowsNotFoundAcrossTenants() {
        InvoiceSagaService svc = new InvoiceSagaService();
        svc.onCdrReceived("tenant-a", "pay-1", "CDR-1");
        svc.onPaymentCaptured("tenant-a", "pay-1", 1000L, "TRY");

        assertThrows(InvoiceNotFoundException.class, () -> svc.getIssuedInvoice("tenant-b", "pay-1"));
        assertTrue(svc.outboxSnapshot("tenant-b").isEmpty());
        assertEquals(1, svc.outboxSnapshot("tenant-a").size());
    }

    @Test
    void rejectsConflictingDuplicateEventsAndInvalidArguments() {
        InvoiceSagaService svc = new InvoiceSagaService();
        svc.onCdrReceived("tenant-a", "pay-9", "CDR-9");
        assertThrows(InvoiceConflictException.class,
            () -> svc.onCdrReceived("tenant-a", "pay-9", "CDR-DIFFERENT"));

        svc.onPaymentCaptured("tenant-a", "pay-9", 5000L, "TRY");
        assertThrows(InvoiceConflictException.class,
            () -> svc.onPaymentCaptured("tenant-a", "pay-9", 6000L, "TRY"));
        assertThrows(InvoiceConflictException.class,
            () -> svc.onPaymentCaptured("tenant-a", "pay-9", 5000L, "USD"));

        assertThrows(IllegalArgumentException.class, () -> svc.onCdrReceived(" ", "pay-9", "CDR-9"));
        assertThrows(IllegalArgumentException.class, () -> svc.onPaymentCaptured("tenant-a", "pay-9", 0L, "TRY"));
        assertThrows(IllegalArgumentException.class, () -> svc.onPaymentCaptured("tenant-a", "pay-9", 100L, "try"));
    }

    @Test
    void delegatesIssuanceToInjectedGibAclPortAndReturnsImmutableOutbox() {
        GibInvoiceIssuerPort customIssuer = command -> "STUB-" + command.tenantId() + "-" + command.paymentId();
        InvoiceSagaService svc = new InvoiceSagaService(customIssuer);
        svc.onCdrReceived("cpo-1", "pay-10", "CDR-10");
        var issued = svc.onPaymentCaptured("cpo-1", "pay-10", 2500L, "TRY");

        assertTrue(issued.isPresent());
        assertEquals("STUB-cpo-1-pay-10", issued.get().invoiceId());

        List<InvoiceSagaService.InvoiceOutboxEvent> snapshot = svc.outboxSnapshot("cpo-1");
        assertThrows(UnsupportedOperationException.class, snapshot::clear);
    }
}
