# EV_PNC_invoicing

Java 26 + Spring Boot 4.1.2 invoicing saga waiting on both `ev.roaming.cdr-received.v1` and `ev.payment.payment-state-changed.v1` (`CAPTURED`) before issuing GİB invoices and publishing `ev.invoice.invoice-state-changed.v1`.

```bash
./gradlew clean check --no-daemon
```
