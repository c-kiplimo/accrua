# Accrua

**Event-driven usage metering, entitlement and billing engine** — the kind of system behind
usage-based pricing at Stripe Billing, Metronome, Orb or Lago, built as a production-grade
reactive Kotlin service.

[![CI](https://github.com/c-kiplimo/accrua/actions/workflows/ci.yml/badge.svg)](https://github.com/c-kiplimo/accrua/actions/workflows/ci.yml)
![Kotlin](https://img.shields.io/badge/Kotlin-2.2-7F52FF?logo=kotlin&logoColor=white)
![Spring Boot](https://img.shields.io/badge/Spring%20Boot-3.5%20WebFlux-6DB33F?logo=springboot&logoColor=white)
![Java](https://img.shields.io/badge/Java-21-ED8B00?logo=openjdk&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![Kafka](https://img.shields.io/badge/Kafka-KRaft-231F20?logo=apachekafka&logoColor=white)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](LICENSE)

Providers grant **allocations** (balances of metered units) to **sponsors**; the sponsors'
**end users** consume them by sending **usage events**. Accrua debits every event in real time,
enforces consumption **rules**, lets unused balance **decay or expire** (breakage), detects
**anomalies** asynchronously, and turns usage into **invoices** with tiered/volume/package pricing —
all on top of an append-only ledger that always reconciles to the stored balance.

> Design rationale, trade-offs and failure-mode analysis: **[SOLUTION_DESIGN.md](SOLUTION_DESIGN.md)**

---

## Highlights

| | |
|---|---|
| **Exactly-once ingestion** | `(tenant, idempotency_key)` unique constraint is the source of truth; Redis is a fail-open fast path. Reusing a key with a different payload is detected and rejected. |
| **No overdraft under concurrency** | Each event is processed in one transaction holding a row lock on its allocation; balance invariants are also `CHECK` constraints. Proven by a test firing 120 parallel requests at a 50-unit balance. |
| **Append-only, self-auditing ledger** | Every balance movement is a ledger entry with a running `balance_after`; a database trigger rejects `UPDATE`/`DELETE`; a reconciliation endpoint replays the ledger against the stored balance. |
| **Transactional outbox → Kafka** | State change and the event announcing it commit atomically; a relay publishes with `FOR UPDATE SKIP LOCKED` (multi-instance safe), consumers retry with back-off and park poison messages on a DLT. |
| **Dynamic rules engine** | Per-event, priority-ordered policies (max event, daily/monthly per-user caps, allocation daily cap, fair-share ratio) with `REJECT` or `FLAG` actions and lazily memoised aggregates. |
| **Breakage: decay & expiry** | Linear or exponential "use it or lose it" decay and hard expiry, run by a horizontally-safe batch job (keyset pagination + `SKIP LOCKED`). |
| **Billing** | Flat, graduated-tiered, volume and package pricing; SUM/COUNT/MAX/AVERAGE/LATEST aggregation; one invoice per sponsor/period/currency, idempotent generation, DRAFT→ISSUED→PAID/OVERDUE/VOID lifecycle. |
| **Anomaly detection** | Z-score of daily usage against zero-filled history plus a large-event ratio test, computed off the hot path by a Kafka consumer, deduplicated per day. |
| **Multi-tenant & secure** | Tenant always derived from the verified JWT, never from the request; scope-based authorization; per-tenant Redis rate limiting. |
| **Operable** | Micrometer/Prometheus metrics, alert rules and a Grafana dashboard, RFC 9457 problem responses with stable error codes, request-id propagation, liveness/readiness probes, structured JSON logs. |
| **Tested for real** | Unit tests for the domain plus integration tests against real PostgreSQL, Redis and Kafka (Testcontainers), with a JaCoCo coverage gate in CI. |

## Architecture

```mermaid
flowchart LR
    client([API clients<br/>JWT bearer]) --> api

    subgraph accrua [Accrua service · Spring WebFlux + Kotlin coroutines]
        api[REST API<br/>auth · validation · rate limit]
        ingest[Ingestion<br/>rules engine · debit]
        alloc[Allocations<br/>& ledger]
        billing[Billing<br/>pricing · invoices]
        jobs[Schedulers<br/>decay · expiry · overdue · invoicing]
        relay[Outbox relay]
        consumer[Anomaly detector<br/>Kafka consumer]
        api --> ingest & alloc & billing
    end

    ingest & alloc & billing & jobs -->|one transaction| pg[(PostgreSQL<br/>state · ledger · outbox)]
    ingest -. idempotency cache .-> redis[(Redis)]
    api -. rate limit .-> redis
    relay -->|poll SKIP LOCKED| pg
    relay -->|publish| kafka[[Kafka]]
    kafka --> consumer
    consumer --> pg
    kafka --> downstream([Downstream consumers<br/>CRM · data warehouse · alerting])
```

**Write path of one usage event** (single PostgreSQL transaction):

```mermaid
sequenceDiagram
    participant C as Client
    participant A as Accrua
    participant R as Redis
    participant P as PostgreSQL
    C->>A: POST /api/v1/events (idempotency_key)
    A->>R: GET idem key (fast path, fail-open)
    alt seen before
        A-->>C: 200 DUPLICATE (original event id)
    end
    A->>P: BEGIN · SELECT allocation FOR UPDATE
    A->>P: lookup idempotency key · validate meter/status/expiry
    A->>P: evaluate rules (memoised aggregates)
    A->>P: INSERT event ON CONFLICT DO NOTHING
    A->>P: UPDATE allocation (version check) · INSERT ledger entry · INSERT outbox
    A->>P: COMMIT
    A->>R: SET idem key (TTL)
    A-->>C: 201 ACCEPTED (remaining balance, warnings)
```

## Quick start

Requirements: Docker. (For running tests locally: JDK 21; Maven is provided by `./mvnw`.)

```bash
docker compose up -d --build            # Accrua + PostgreSQL + Redis + Kafka
docker compose --profile monitoring up -d   # optional: + Prometheus (:9090) + Grafana (:3000)
```

Open **http://localhost:8080/swagger-ui.html** for the interactive API docs.

The `local` profile used by docker compose exposes a development token endpoint
(disabled in every other profile):

```bash
TOKEN=$(curl -s -X POST localhost:8080/dev/token -H 'Content-Type: application/json' \
  -d '{"tenant_id":"demo","scopes":["admin","ops"]}' | jq -r .access_token)
AUTH="Authorization: Bearer $TOKEN"
```

### Walkthrough

```bash
# 1. A meter: LLM tokens with graduated pricing
METER=$(curl -s localhost:8080/api/v1/meters -H "$AUTH" -H 'Content-Type: application/json' -d '{
  "code": "llm_tokens", "name": "LLM tokens", "unit": "tokens", "aggregation": "SUM", "currency": "USD",
  "pricing": {"type": "tiered", "tiers": [
     {"up_to": 1000000, "unit_price": 0.000002},
     {"up_to": null,    "unit_price": 0.000001}]}}' | jq -r .id)

# 2. An allocation: 5M tokens for sponsor "acme", 1%/day linear decay
ALLOC=$(curl -s localhost:8080/api/v1/allocations -H "$AUTH" -H 'Content-Type: application/json' -d "{
  \"sponsor_id\": \"acme\", \"provider_id\": \"openmodels\", \"meter_id\": \"$METER\",
  \"total_amount\": 5000000, \"decay\": {\"type\": \"LINEAR\", \"rate_per_day\": 0.01}}" | jq -r .id)

# 3. A rule: no end user may burn more than 200k tokens a day
curl -s localhost:8080/api/v1/rules -H "$AUTH" -H 'Content-Type: application/json' \
  -d '{"name": "daily user cap", "type": "END_USER_DAILY_LIMIT", "threshold": 200000}'

# 4. Usage — send it twice: the retry is recognised as a duplicate
for i in 1 2; do
curl -s localhost:8080/api/v1/events -H "$AUTH" -H 'Content-Type: application/json' -d "{
  \"allocation_id\": \"$ALLOC\", \"meter_id\": \"$METER\", \"end_user_id\": \"alice\",
  \"event_type\": \"chat_completion\", \"amount\": 1532, \"idempotency_key\": \"req-7f3a\"}" | jq
done

# 5. Balance, ledger and reconciliation
curl -s localhost:8080/api/v1/allocations/$ALLOC -H "$AUTH" | jq '{status, remaining_amount, utilization}'
curl -s localhost:8080/api/v1/allocations/$ALLOC/ledger -H "$AUTH" | jq
curl -s localhost:8080/api/v1/allocations/$ALLOC/reconciliation -H "$AUTH" | jq

# 6. Role views and billing
curl -s localhost:8080/api/v1/views/sponsors/acme -H "$AUTH" | jq
curl -s localhost:8080/api/v1/invoices/generate -H "$AUTH" -H 'Content-Type: application/json' \
  -d "{\"sponsor_id\": \"acme\", \"period_start\": \"$(date -u -d '-1 day' +%FT%TZ)\", \"period_end\": \"$(date -u +%FT%TZ)\"}" | jq
```

## API

All endpoints are under `/api/v1`, use `snake_case` JSON and return errors as
`application/problem+json` with a stable `code`.

| Area | Endpoints | Scope |
|---|---|---|
| Ingestion | `POST /events` · `POST /events/batch` (≤1000, per-event outcome) | `events:write` |
| Meters | `POST /meters` · `GET /meters[/{id}]` · `PUT /meters/{id}/pricing` · `POST /meters/{id}/deactivate` · `POST /meters/{id}/quote` | `admin` (GET: `usage:read`) |
| Allocations | `POST /allocations` · `GET /allocations[/{id}]` · `POST /allocations/{id}/suspend\|reactivate\|cancel\|adjustments` | `admin` (GET: `usage:read`) |
| Ledger | `GET /allocations/{id}/ledger` (keyset paging) · `/statement` · `/reconciliation` | `usage:read` |
| Usage | `GET /allocations/{id}/usage` · `GET /allocations/{id}/usage/summary` | `usage:read` |
| Rules | `POST /rules` · `GET /rules[/{id}]` · `DELETE /rules/{id}` | `admin` |
| Billing | `POST /invoices/generate` · `GET /invoices[/{id}]` · `POST /invoices/{id}/issue\|pay\|void` | `admin` (GET: `usage:read`) |
| Views | `GET /views/providers/{id}` · `/views/sponsors/{id}` · `/views/end-users/{id}` | `usage:read` |
| Anomalies | `GET /anomalies` | `usage:read` |
| Operations | `POST /operations/decay-runs` · `POST /operations/overdue-runs` | `ops` |

Ingestion responses: **201** accepted (debited) · **200** duplicate (nothing debited) ·
**422** rejected with a `reason` such as `insufficient_balance`, `rule_violation`,
`allocation_not_active`, `allocation_expired`, `meter_mismatch`, `idempotency_key_reused`,
`event_too_old` · **429** tenant rate limit.

## Domain at a glance

| Concept | What it models |
|---|---|
| **Meter** | What is measured (`unit`), how a period's events reduce to one quantity (`SUM`, `COUNT`, `MAX`, `AVERAGE`, `LATEST`), and the **pricing model**: `flat`, `tiered` (graduated), `volume` (all units at the reached tier), `package` (blocks). |
| **Allocation** | Units granted by a provider to a sponsor. `remaining = total − used − forfeited`. Lifecycle `ACTIVE ⇄ SUSPENDED`, `ACTIVE → DEPLETED → (top-up) → ACTIVE`, terminal `EXPIRED`/`CANCELLED`. Optional `LINEAR` / `EXPONENTIAL` decay and `expires_at`. |
| **Usage event** | Immutable fact; `occurred_at` (when it happened) is separate from `received_at`, so late events land in the right billing period and rule window. |
| **Ledger entry** | `ALLOCATION`, `USAGE`, `DECAY`, `EXPIRATION`, `CANCELLATION`, `ADJUSTMENT` with signed amount and `balance_after`. |
| **Rule** | `MAX_EVENT_AMOUNT`, `END_USER_DAILY_LIMIT`, `END_USER_MONTHLY_LIMIT`, `ALLOCATION_DAILY_LIMIT`, `END_USER_SHARE_LIMIT`; action `REJECT` or `FLAG`; optional allocation/meter scope; priority order. |
| **Invoice** | One per sponsor × period × currency; line items carry the full pricing breakdown. |
| **Anomaly** | `DAILY_USAGE_SPIKE` or `LARGE_EVENT`, severity `MEDIUM`/`HIGH`, one per user/type/day. |

Kafka topics (envelope: `event_id`, `event_type`, `tenant_id`, `occurred_at`, `data`):
`accrua.usage.recorded`, `accrua.allocation.changed`, `accrua.invoice.changed`,
`accrua.anomaly.detected`, each with a `.DLT` dead-letter topic.

## Testing

```bash
./mvnw test      # unit tests only (no Docker needed)
./mvnw verify    # unit + integration tests (Docker) + merged JaCoCo report & coverage gate
```

Integration tests boot the whole application against real **PostgreSQL 16, Redis 7 and Kafka**
containers and call it over HTTP with real signed JWTs. Every test uses a fresh random tenant,
which doubles as a tenant-isolation check. Notable scenarios:

- 120 parallel debits against a 50-unit allocation → exactly 50 accepted, balance 0, ledger reconciled
- 40 parallel retries of one idempotency key → exactly 1 accepted, 39 duplicates
- ingestion → outbox → Kafka → consumer → anomaly persisted, end to end
- decay and expiry jobs, invoice generation across currencies and pricing models, invoice lifecycle
- database-level enforcement: the ledger trigger rejects `UPDATE`
- authorization matrix: missing/expired/tenant-less tokens, scope separation, cross-tenant access

The coverage report is written to `target/site/jacoco/index.html`; CI publishes it as an artifact.

## Configuration

Everything is configured through `application.yml` / environment variables. The most relevant:

| Variable / property | Default | Purpose |
|---|---|---|
| `R2DBC_URL`, `JDBC_URL`, `DB_USERNAME`, `DB_PASSWORD` | localhost | PostgreSQL (R2DBC at runtime, JDBC for Flyway) |
| `REDIS_HOST`, `REDIS_PORT` | localhost:6379 | Idempotency cache and rate limiter (both fail open) |
| `KAFKA_BOOTSTRAP_SERVERS`, `ACCRUA_KAFKA_ENABLED` | localhost:9092, `true` | Outbox relay and anomaly consumer |
| `JWT_ISSUER_URI` / `JWT_JWK_SET_URI` | – | Production token validation via your IdP |
| `ACCRUA_JWT_SECRET` | – | HS256 secret (development/testing) |
| `accrua.rate-limit.requests-per-second` | 2000 | Per-tenant ingestion requests per second |
| `accrua.decay.cron` | every 15 min | Decay and expiry job |
| `accrua.billing.invoice-generation-cron` | 1st of month 00:30 UTC | Bill the previous month |
| `accrua.billing.payment-terms` | 30d | Due date offset when issuing |
| `accrua.anomaly.*` | z ≥ 3, ratio ≥ 5, 7 days history | Detector sensitivity |
| `accrua.ingestion.max-event-age` | 7d | Oldest accepted `occurred_at` |

## Observability

Prometheus metrics at `/actuator/prometheus` (alert rules in [`monitoring/alerts.yml`](monitoring/alerts.yml),
dashboard in [`monitoring/grafana`](monitoring/grafana)):

`accrua_events_ingested_total{status,reason}` · `accrua_events_ingest_latency_seconds` ·
`accrua_events_units_total{meter}` · `accrua_outbox_pending` · `accrua_outbox_published_total` ·
`accrua_outbox_failures_total` · `accrua_breakage_units_total{kind}` ·
`accrua_anomalies_detected_total{type,severity}` · `accrua_invoices_generated_total` ·
`accrua_ratelimit_throttled_total` · plus standard JVM, HTTP, R2DBC pool and Kafka client metrics.

Probes: `/actuator/health/liveness`, `/actuator/health/readiness`. Logs are JSON in the `prod` profile.

## Project layout

```
src/main/kotlin/com/accrua
├── allocation/   allocation aggregate, lifecycle, ledger statement & reconciliation
├── anomaly/      statistical detector, Kafka consumer, anomaly store
├── billing/      invoice aggregate, generation, lifecycle, schedulers
├── common/       errors → problem details, tenant resolution, SQL/JSON helpers
├── config/       security, Kafka, web, OpenAPI, typed properties, dev tokens
├── decay/        decay & expiry job, operations endpoints
├── ledger/       append-only ledger repository and writer
├── meter/        meters, pricing models, quotes
├── metering/     ingestion pipeline, idempotency cache, rate limiter, usage queries
├── outbox/       transactional outbox and Kafka relay
├── rules/        rules engine and rule management
└── views/        provider / sponsor / end-user read models
src/main/resources/db/migration   Flyway schema (constraints, trigger, indexes)
```

## Tech stack

Kotlin 2.2 · Java 21 · Spring Boot 3.5 (WebFlux, Security OAuth2 Resource Server, Data R2DBC, Kafka,
Actuator) · Kotlin coroutines · PostgreSQL 16 + Flyway · Redis · Apache Kafka (KRaft) ·
Micrometer/Prometheus/Grafana · springdoc-openapi · JUnit 5, Kotest assertions, MockK,
Testcontainers, Awaitility, JaCoCo · Docker, GitHub Actions, Dependabot.

## License

[Apache 2.0](LICENSE)
