# EV_PNC_invoicing

Java 26 + Spring Boot 4.1.2 (Gradle `9.8.2`, zero Kotlin per `ADR-0012 rev 0.4`) invoicing saga waiting on both `ev.roaming.cdr-received.v1` and `ev.payment.payment-state-changed.v1` (`CAPTURED`) keyed by `paymentId` before issuing GİB e-Arşiv/e-Fatura invoices and emitting `ev.invoice.invoice-state-changed.v1` (`X-12` Wave 2 commercial repository).

## Verification
```bash
./gradlew clean check --no-daemon
```

Apache-2.0.
