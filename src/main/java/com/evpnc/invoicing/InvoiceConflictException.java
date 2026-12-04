package com.evpnc.invoicing;

/**
 * Domain exception raised when conflicting saga payloads arrive for the same tenant and paymentId.
 */
public class InvoiceConflictException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public InvoiceConflictException(String message) {
        super(message);
    }
}
