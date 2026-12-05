# EV_PNC_invoicing

Java 26 + Spring Boot 4.1.2 (Gradle `9.8.2`, zero Kotlin per [`ADR-0012`](https://github.com/COPUR/EV_PNC_docs/blob/main/docs/architecture/kafka-backend/adr/0012-runtime-and-frameworks.md)) invoicing saga waiting on both `ev.roaming.cdr-received.v1` and `ev.payment.payment-state-changed.v1` (`CAPTURED`) keyed by `paymentId` before issuing GİB e-Arşiv/e-Fatura invoices via the `V-01` ACL and emitting `ev.invoice.invoice-state-changed.v1` (`X-12` Wave 2 commercial repository).

## 1. Point of View and value pitch

- **Point of view:** Built for EV PnC finance and tax-operations teams, eMSP billing operators, and partner CPOs who need an idempotent, audit-ready fiscal boundary between real-time charging/payment events and Türkiye's GİB e-Arşiv/e-Fatura reporting ecosystem.
- **Business value:** Guarantees that exactly one fiscal invoice is issued per settled charging session (`paymentId`) only after both energy delivery (`CDR`) and payment settlement (`CAPTURED`) are confirmed, preventing premature tax liabilities, duplicate fiscal documents, and exposure of driver PII on the event backbone.
- **Product value:** Provides a clean API-first invoice lookup and saga ingestion contract (walking skeleton open in [`INV-1`](https://github.com/COPUR/EV_PNC_invoicing/pull/2)) plus a deterministic `ev.invoice.invoice-state-changed.v1` outbox stream while isolating GİB private-integrator SOAP/REST protocol details behind the `V-01` anti-corruption layer (`INV-02`).

## 2. Exposed services and contracts

The table below will be generated from (and validated against) the repository API manifest once the `PLT-76` two-repo CI pilot lands; CI fails on drift once enabled. No `.api-manifest.yaml` / `api-manifest.yaml` exists on `main` yet (`PLT-70`), so the rows below document the current repository state and planned contract surfaces faithfully.

| Service | Interface (REST / event / MCP) | Version | Exposure (public / partner / internal) | Spec (Swagger / OpenAPI / AsyncAPI / MCP) | ASP catalog |
|---|---|---|---|---|---|
| `invoicing-api` *(REST surface open in `INV-1` PR #2, not yet merged to `main`)* | REST | `0.1.0` | `internal` *(consumed via `EV_PNC_api-gateway` & `EV_PNC_payments`)* | Pending `INV-1` merge & `PLT-76` manifest (`components_v2_1.csv`: [`invoicing-api`](https://github.com/COPUR/EV_PNC_docs/blob/main/docs/architecture/kafka-backend/tools/components_v2_1.csv)) | Pending `PLT-76` pilot & `PLT-80` (`COPUR/Api-Souq-Plus`) |
| `ev.invoice.invoice-state-changed.v1` *(currently recorded in in-memory outbox snapshot on `main`; Kafka producer pending `PLT-1` / `X-02`)* | event (Kafka) | `v1` | `internal` *(consumed by `EV_PNC_pilot-analytics` & notification consumers)* | Defined in [`topics.csv`](https://github.com/COPUR/EV_PNC_docs/blob/main/docs/architecture/kafka-backend/tools/topics.csv); AsyncAPI schema pending `PLT-71` / `PLT-75` | Pending `PLT-76` pilot & `PLT-80` (`COPUR/Api-Souq-Plus`) |

## 3. ASP registration (Api-Souq-Plus)

- **Manifest:** Pending `PLT-70` schema decision and `PLT-76` two-repo pilot (no manifest file on `main` yet).
- **Last registered:** Not yet registered — gated on `PLT-76` (`EV_PnC_Consent_contracts` + pilot runtime repo) and `PLT-80` (Souq.com branding check) for `COPUR/Api-Souq-Plus`. Do not hand-edit ASP badges or SHA metadata once automated sync is enabled.
- **How it stays current:** On every push to `main` and on every **release tag**, a GitHub App scoped to `COPUR/Api-Souq-Plus` (no cross-repo write PATs) will open or update a per-service shard PR. Re-import is idempotent (same commit SHA and specs produce no spurious diff); OpenAPI 3.x is stored as 3.1 (Swagger 2.0 converted to 3.1), breaking changes are tracked via `oasdiff`, and the README badge / last-registered version update happens in that registry PR or a small release PR.

## 4. Architecture Vision (BDAT)

- **Vision last reviewed:** `2026-12-04 Europe/Istanbul` — Business: pending `business-architect` review (`INV-9`); Data: pending `data-architect` review; Application: pending `application-architect` review; Technology: pending `technology-architect` & `cicd-devsecops` review. Next review due `2027-03-04` (90 days, Target-5 core domain).
- **ADRs, specs and diagrams:**
  - Programme ADRs (`COPUR/EV_PNC_docs`): [`ADR-0006` Guest pricing](https://github.com/COPUR/EV_PNC_docs/blob/main/docs/adr/0006-guest-pricing.md), [`ADR-0010` Event contracts](https://github.com/COPUR/EV_PNC_docs/blob/main/docs/architecture/kafka-backend/adr/0010-event-contracts-and-topic-conventions.md), [`ADR-0011` Delivery guarantees & sagas](https://github.com/COPUR/EV_PNC_docs/blob/main/docs/architecture/kafka-backend/adr/0011-delivery-guarantees-and-sagas.md), [`ADR-0012` Runtime & frameworks](https://github.com/COPUR/EV_PNC_docs/blob/main/docs/architecture/kafka-backend/adr/0012-runtime-and-frameworks.md), [`ADR-0013` Personal data on the log](https://github.com/COPUR/EV_PNC_docs/blob/main/docs/architecture/kafka-backend/adr/0013-personal-data-on-the-log.md), [`ADR-0020` Türkiye dual-region Managed K8s](https://github.com/COPUR/EV_PNC_docs/blob/main/docs/adr/0020-turkiye-dual-region-managed-k8s-hosting.md), [`ADR-0021` Zero-Python](https://github.com/COPUR/EV_PNC_docs/blob/main/docs/adr/0021-zero-python-enterprise-stack-guardrail.md), [`ADR-0022` Redis Streams/outbox](https://github.com/COPUR/EV_PNC_docs/blob/main/docs/adr/0022-redis-caching-pubsub-streams-tracing-resilience-guardrail.md), [`ADR-0023` Kafka Strimzi/KRaft](https://github.com/COPUR/EV_PNC_docs/blob/main/docs/adr/0023-kafka-strimzi-kraft-consumer-resilience-and-tracing-guardrail.md).
  - Architecture diagrams: [`platform-c4-landscape.svg`](https://github.com/COPUR/EV_PNC_docs/blob/main/docs/architecture/diagrams/platform-c4-landscape.svg) and [`nine-pillar-sync-async-blueprint.svg`](https://github.com/COPUR/EV_PNC_docs/blob/main/docs/architecture/diagrams/nine-pillar-sync-async-blueprint.svg).

```mermaid
flowchart LR
    CDR["EV_PNC_ocpi-emsp / hub-gateway\nev.roaming.cdr-received.v1"] -->|"key: paymentId"| Join["InvoiceSagaService\nDual-Event Join + Idempotency"]
    PAY["EV_PNC_payments\nev.payment.payment-state-changed.v1\n(CAPTURED)"] -->|"key: paymentId"| Join
    Join -->|"GibInvoiceIssuerPort (ACL)"| GIB["V-01 GIB Private Integrator\n(e-Arsiv / e-Fatura)\n[Stub until V-01 / ADR-0017]"]
    Join -->|"transactional outbox"| Outbox["ev.invoice.invoice-state-changed.v1"]
    Outbox --> Analytics["EV_PNC_pilot-analytics & Consumers"]
```

### 4.1 Business (owner: `business-architect`)

- **Current state:** `InvoiceSagaService` on `main` implements the `X-12` dual-event join (`ev.roaming.cdr-received.v1` + `ev.payment.payment-state-changed.v1` `CAPTURED` keyed by `paymentId`) and emits `ev.invoice.invoice-state-changed.v1` in-memory. An OpenAPI 3.1.0 walking skeleton is open in `INV-1` (PR #2). No formal domain brief, personas/journeys, full KPI dictionary, or ratified `V-01` issuer model exists yet.
- **Target vision:** Target-5 core commercial invoicing capability supporting registered driver invoicing (owner-only recipient resolution at issue time per `P2-14`) and tourist/guest VAT-inclusive receipts (`TR-07` / `NAV-2` handoff `GET /v1/guest/receipts/{paymentId}`), deterministic single-invoice-per-`paymentId` idempotency, and clean separation of fiscal issuance across `ADR-0006` eMSP resale vs `TR-01` Option E agency fallback.
- **Gaps:** `V-01` GİB issuer model & private integrator selection (`INV-02` / reserved `ADR-0017`); tax determination on loyalty bonus-as-discount vs payment/voucher instrument ([`03-repo-and-kanban-updates.md`](https://github.com/COPUR/EV_PNC_docs/blob/main/docs/architecture/kafka-backend/03-repo-and-kanban-updates.md)); `TR-01` Option E `merchantOfRecord` fiscal responsibility sign-off; formal Invoicing domain brief, personas/journeys, KPI dictionary, and `DEC-2` (`X-12`) ratification in `components.csv`.

### 4.2 Data (owner: `data-architect`)

- **Current state:** In-memory only on `main` (`ConcurrentHashMap` join maps `cdrByPayment`, `capturedAmountByPayment`, `issuedByPayment` and `CopyOnWriteArrayList` outbox). Zero PII is stored or emitted (`paymentId`, `cdrId`, `invoiceId` only per `ADR-0013`); monetary amounts use integer `totalMinor` (`TRY` kuruş / `EUR` cents).
- **Target vision:** PostgreSQL persistence keyed by `(tenant_id, payment_id)` with transactional outbox (`ADR-0022` Tier 1; Redis Pub/Sub strictly banned), issue-time recipient resolution from `driverRef` (never from license plate alone per `ADR-0013` §4), statutory Tax Procedure Law (VUK) invoice retention decoupled from KVKK personal-data erasure, and Türkiye dual-region residency (`ADR-0020`).
- **Gaps:** PostgreSQL + Flyway schema and outbox relay implementation; authorized recipient-resolver integration at issue time (`P0-16` / `P2-14`); formal VUK statutory retention vs KVKK erasure runbook.

### 4.3 Application (owner: `application-architect`)

- **Current state:** Minimal Spring Boot `InvoicingApplication` and `InvoiceSagaService` on `main`; OpenAPI `3.1.0` contract (`openapi/invoicing-v1.yaml`), thin `InvoiceController`, RFC 9457 `GlobalExceptionHandler`, tenant isolation, and `V-01` `GibInvoiceIssuerPort` / `StubGibInvoiceIssuerAdapter` are open in `INV-1` (PR #2).
- **Target vision:** API-first `invoicing-api` (`/v1/invoices/*`), resilient Kafka consumers for `ev.roaming.cdr-received.v1` and `ev.payment.payment-state-changed.v1` using `AckMode.MANUAL_IMMEDIATE`, `CooperativeStickyAssignor`, `@RetryableTopic`, and DLT (`ADR-0023`), W3C `traceparent` propagation, and `V-01` GİB SOAP/REST private-integrator ACL adapter (`INV-02`).
- **Gaps:** Merge `INV-1` PR #2 (OpenAPI 3.1 + controller + `V-01` ACL port); wire Kafka consumers/outbox once `PLT-1` (`X-02`) lands; implement `V-01` private-integrator adapter (`INV-02`) after `V-01` / `ADR-0017` sign-off.

### 4.4 Technology (owner: `technology-architect`; `cicd-devsecops` for the pipeline)

- **Current state:** `build.gradle` sets `JavaLanguageVersion.of(26)` with Spring Boot `4.1.2` and `io.spring.dependency-management` `1.1.7`; Gradle wrapper `9.8.2` (`gradle-wrapper.properties`); zero Python (`ADR-0021`). `Dockerfile` uses pinned `eclipse-temurin:25-jre-alpine` and non-root `USER 10001`. Workflows: `ci.yml` (`temurin` Java `"26"`, `./gradlew clean check --no-daemon`), `auditor.yml` (`@f00e29f8dac1ac64220e071509e8bd3d220c6e66`, `forbid-python: true`), and `review.yml` (Gemini switch open in PR #1 `@36e19a311ccfc7b4b09befa247e1b9a1ea86e251`).
- **Target vision:** `options.release.set(25)` + `-Xlint:all -Werror` aligned with `eclipse-temurin:25-jre-alpine`, Checkstyle `10.26.1` (`maxErrors = 0`, `maxWarnings = 0`) + JaCoCo `0.8.15` (`>= 85%` LINE coverage), Strimzi 1.3.1 / Kafka 4.3.2 KRaft + PostgreSQL on Türkiye dual-region Managed K8s (`ADR-0020`), `PLT-76` manifest drift CI check, and idempotent `COPUR/Api-Souq-Plus` registration via scoped GitHub App.
- **Gaps:** Merge PR #1 (`review.yml` Gemini `@36e19a31`); merge `INV-1` PR #2 (Checkstyle/JaCoCo/`release=25` gate); wire `PLT-76` manifest/ASP CI sync once pilot completes.

## 5. Domain position, rules, KPIs and compliance

- **Domain position:** `Invoicing` / `Issuing, GİB tax authority ACL, CDR + Payment Capture join` / `Idempotent fiscal invoice issuance` (Core domain, Target `5 / 5`). Neighbours: `EV_PNC_payments` (upstream supplier of `ev.payment.payment-state-changed.v1` `CAPTURED`), `EV_PNC_ocpi-emsp` / `EV_PNC_hub-gateway` (upstream supplier of `ev.roaming.cdr-received.v1`), `EV_PNC_loyalty` (peer context for bonus-as-discount question `V-01`), `EV_PNC_pilot-analytics` & notification consumers (downstream subscribers of `ev.invoice.invoice-state-changed.v1`), and `V-01` GİB private integrator (external generic subdomain behind ACL).
- **Key business rules:**
  - `INV-R1` (`ADR-0011` / `X-12`): Dual-event join completeness — invoice issuance waits for BOTH `ev.roaming.cdr-received.v1` and `ev.payment.payment-state-changed.v1` (`CAPTURED`) keyed by `paymentId`.
  - `INV-R2` (`ADR-0011` §5): Strict idempotency — at most one issued invoice per `paymentId`; duplicate identical events are no-ops, while conflicting payloads must fail explicitly without mutating issued fiscal records.
  - `INV-R3` (`ADR-0013` / `P2-14`): Zero PII on Kafka topics — recipient tax identity is resolved strictly under authorization at issue time (owner on session date, never derived from license plate alone).
  - `INV-R4` (`V-01`): External GİB e-Arşiv/e-Fatura issuance remains isolated behind an ACL port with zero tax credentials until `V-01` / `ADR-0017` is ratified.
- **KPIs:** Invoice Issuance Success Rate (`ISSUED / CAPTURED+CDR pairs`), Dual-Event Join Latency (`p95`), Idempotent Duplicate Suppression Rate, GİB ACL Failure / DLT Rate, and Guest VAT Receipt Availability (`KPI-5` / `NAV-2` handoff). *(Formal KPI dictionary formulas & thresholds pending Target-5 domain brief.)*
- **Regulatory notes & Open Counsel / Tax Questions (Not Invented):**
  - Governed by Türkiye GİB e-Arşiv/e-Fatura regulations, Tax Procedure Law (VUK) archival duties, KVKK Law No. 6698 (`ADR-0013` pseudonymous log separation), and `TR-01` / `ADR-0006` merchant-of-record rules.
  - **Open (`V-01` / `ADR-0017`):** Selection of GİB e-Arşiv/e-Fatura private integrator and issuer model (Tax Adviser + PO — open; see [`TODO.md`](TODO.md) & `INV-02`).
  - **Open (`03-repo-and-kanban-updates.md` / `OQ-LOY-04`):** Whether loyalty bonus redemption is treated as a VAT-base invoice discount or a post-tax payment/voucher instrument (Tax Adviser + PO + `V-01` — open; do not invent tax conclusions).
  - **Open (`TR-01` Option E):** Impact of `TR-01` agency fallback (`merchantOfRecord = CPO` vs `EMSP`) on invoice issuer identity and guest receipt attribution (Legal Counsel + Tax Adviser — open).
  - **Open (`DEC-2` / `X-12`):** Formal `DEC-2` PO ratification adding `EV_PNC_invoicing` components to `EV_PNC_docs/packaging/components.csv` (see `INV-1`).
- **Requirements:** [`BACKLOG.md`](BACKLOG.md) (`X-12 / INV-01`, `INV-02 / V-01`), [`TODO.md`](TODO.md), `INV-1`, `INV-9`, [`ADR-0010`](https://github.com/COPUR/EV_PNC_docs/blob/main/docs/architecture/kafka-backend/adr/0010-event-contracts-and-topic-conventions.md), [`ADR-0011`](https://github.com/COPUR/EV_PNC_docs/blob/main/docs/architecture/kafka-backend/adr/0011-delivery-guarantees-and-sagas.md), [`ADR-0013`](https://github.com/COPUR/EV_PNC_docs/blob/main/docs/architecture/kafka-backend/adr/0013-personal-data-on-the-log.md).
- **Business-depth rating:** `2 / 5` (Target `5 / 5`) — last reviewed `2026-12-04 Europe/Istanbul` by `application-architect` (`INV-9` PoV/BDAT README pass; formal `business-architect` and BDAT layer-owner reviews pending). Next pass due `2027-03-04` (90 days) or upon closure of `DEC-2` (`X-12`), `V-01` (`ADR-0017`), `INV-1`, and `INV-02`.

## Verification

```bash
./gradlew clean check --no-daemon
```

## License

Apache-2.0.
