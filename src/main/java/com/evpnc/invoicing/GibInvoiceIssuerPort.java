package com.evpnc.invoicing;

/**
 * Anti-corruption port for the V-01 GIB e-Arsiv/e-Fatura issuer integration.
 */
public interface GibInvoiceIssuerPort {

    record GibIssueCommand(
        String tenantId,
        String paymentId,
        String cdrId,
        long totalMinor,
        String currency
    ) {}

    String issueInvoiceReference(GibIssueCommand command);
}
