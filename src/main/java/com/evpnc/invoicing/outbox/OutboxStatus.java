package com.evpnc.invoicing.outbox;
import java.util.Locale;
/** Lifecycle status of an entry in {@code public.invoice_outbox_events}. */
public enum OutboxStatus { PENDING, IN_FLIGHT, PUBLISHED, FAILED, DEAD_LETTER;
    public boolean isUnpublished() { return this == PENDING || this == IN_FLIGHT || this == FAILED; }
    public static OutboxStatus parseFilterStatus(String raw) {
        if (raw == null || raw.isBlank()) { throw new IllegalArgumentException("Status must not be blank"); }
        String n = raw.trim().toUpperCase(Locale.ROOT);
        return "FAILED_RETRYABLE".equals(n) ? FAILED : OutboxStatus.valueOf(n); } }
