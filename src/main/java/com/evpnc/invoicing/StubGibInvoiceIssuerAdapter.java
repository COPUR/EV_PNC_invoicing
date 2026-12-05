package com.evpnc.invoicing;

import java.util.Objects;
import org.springframework.stereotype.Component;

/**
 * Deterministic V-01 GIB ACL stub adapter with zero external tax credentials or network calls.
 */
@Component
public class StubGibInvoiceIssuerAdapter implements GibInvoiceIssuerPort {

    @Override
    public String issueInvoiceReference(GibIssueCommand command) {
        Objects.requireNonNull(command, "command must not be null");
        return "GIB-" + command.paymentId();
    }
}
