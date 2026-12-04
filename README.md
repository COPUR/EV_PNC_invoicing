# EV_PNC_invoicing

Java 26 + Spring Boot 4.1.2 (Gradle `9.8.2`, zero Kotlin per `ADR-0012 rev 0.4`, bytecode `release=25`) invoicing saga waiting on both `ev.roaming.cdr-received.v1` and `ev.payment.payment-state-changed.v1` (`CAPTURED`) keyed by `(tenantId, paymentId)` before issuing GİB e-Arşiv/e-Fatura invoices via the `V-01` ACL port (`GibInvoiceIssuerPort`, stubbed locally with zero real tax credentials) and emitting `ev.invoice.invoice-state-changed.v1` (`X-12` Wave 2 commercial repository).

## API Contract & Walking Skeleton

- OpenAPI `3.1.0` specification: [`openapi/invoicing-v1.yaml`](openapi/invoicing-v1.yaml)
- Endpoints:
  - `GET /v1/invoices/{paymentId}` — tenant-scoped issued invoice lookup (`totalMinor` + ISO `currency`)
  - `POST /v1/invoices/events/cdr` — idempotent CDR arrival ingestion (`202` pending / `200` issued)
  - `POST /v1/invoices/events/payment-captured` — idempotent payment capture ingestion (`202` pending / `200` issued)
  - `GET /v1/invoices/outbox` — tenant-scoped `ev.invoice.invoice-state-changed.v1` outbox snapshot
- Required/correlation headers: `X-Tenant-Id`, `X-Request-ID`, W3C `traceparent`.
- Errors: strict RFC 9457 `application/problem+json` (`ProblemDetails`), zero PII.

## Prerequisites

- JDK 26 (`options.release = 25` compiled with `-Xlint:all -Werror`)
- Gradle Wrapper (`./gradlew`, pinned to Gradle `9.8.2`)

## How to Run

```bash
./gradlew bootRun --no-daemon
```

Verify health probes once running:

```bash
curl -fsS http://localhost:8080/actuator/health
curl -fsS http://localhost:8080/actuator/health/liveness
curl -fsS http://localhost:8080/actuator/health/readiness
```

## Verification

Run the full verification suite (Checkstyle `10.26.1` with `maxErrors = 0` / `maxWarnings = 0`, unit tests, `@WebMvcTest` contract/validation tests, `@SpringBootTest(RANDOM_PORT)` walking-skeleton smoke test, and JaCoCo `>= 0.85` LINE coverage gate):

```bash
./gradlew clean check --no-daemon
```

Apache-2.0.
