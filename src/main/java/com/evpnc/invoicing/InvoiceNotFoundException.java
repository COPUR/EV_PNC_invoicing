package com.evpnc.invoicing;

/**
 * Domain exception raised when an issued invoice does not exist for the requested tenant and paymentId.
 */
public class InvoiceNotFoundException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public InvoiceNotFoundException(String paymentId) {
        super("Issued invoice not found for paymentId: " + paymentId);
    }
}
