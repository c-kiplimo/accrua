# Accrua — Solution Design

This document explains **what** Accrua does, **how** it is built, and **why** each significant
decision was made, including the alternatives that were rejected and the failure modes the
design protects against. For setup and API usage see the [README](README.md).

---

## 1. Problem

Usage-based pricing replaces "N units per month" plans with continuous metering. Fixed-cycle
allocation fails in predictable ways:

| Failure mode | Effect |
|---|---|
| Under-provisioning | Heavy users hit the cap mid-cycle; service is disrupted until a manual top-up. |
| Over-provisioning | Light users pay for unused quota; unused value is never accounted for (untracked breakage). |
| Opaque billing | One monthly total cannot explain *who* consumed *what*, *when*. |
| Double counting / lost events | Retries and crashes silently over- or under-bill. |
| Manual intervention | Top-ups, adjustments and expiry handled by hand and spreadsheets. |

Accrua meters each consumption event as it happens, enforces policy on it, keeps an auditable
balance, and settles on verified usage.

### Goals

1. **Correctness first.** Never overdraw, never count an event twice, never lose a balance movement.
2. **Auditability.** Every balance can be explained and recomputed from an immutable ledger.
3. **Low-latency ingestion** with bounded, predictable work per event.
4. **Horizontal scalability** of stateless API instances and background jobs.
5. **Multi-tenancy** with isolation that cannot be bypassed by a client.
6. **Operability:** metrics, alerts, health probes, structured errors and logs.

### Non-goals (for this version)

Payment collection (Accrua records payments, it does not charge cards), tax calculation,
proration of mid-cycle plan changes, multi-region active-active writes, a UI.

---

## 2. Domain model

```mermaid
erDiagram
    METER ||--o{ ALLOCATION : "measured by"
    ALLOCATION ||--o{ USAGE_EVENT : "consumed by"
    ALLOCATION ||--o{ LEDGER_ENTRY : "balance history"
    ALLOCATION ||--o{ ANOMALY : "flagged on"
    METER ||--o{ INVOICE_LINE_ITEM : "priced by"
    INVOICE ||--|{ INVOICE_LINE_ITEM : contains
    USAGE_RULE }o--o| ALLOCATION : "scoped to"
    USAGE_RULE }o--o| METER : "scoped to"

    METER { uuid id string code string unit enum aggregation jsonb pricing char3 currency }
    ALLOCATION { uuid id string sponsor_id string provider_id numeric total numeric used numeric forfeited enum status enum decay_type numeric decay_rate timestamptz expires_at bigint version }
    USAGE_EVENT { uuid id string end_user_id numeric amount timestamptz occurred_at timestamptz received_at string idempotency_key }
    LEDGER_ENTRY { uuid id bigint seq enum entry_type numeric amount numeric balance_after uuid reference_id }
    USAGE_RULE { uuid id enum rule_type numeric threshold enum action int priority }
    INVOICE { uuid id string number string sponsor_id char3 currency timestamptz period_start timestamptz period_end numeric total enum status }
    INVOICE_LINE_ITEM { uuid id numeric quantity numeric amount jsonb breakdown }
    ANOMALY { uuid id enum anomaly_type enum severity numeric score date detected_on }
```

**Parties.** A *provider* grants an *allocation* of a *meter*'s units to a *sponsor* (an
organisation); the sponsor's *end users* consume it. The same data is projected into three
role-specific views (provider: grants, consumption, breakage; sponsor: balances, top consumers,
depletion forecast, spend; end user: personal consumption).

**Balance invariant.** `remaining = total − used − forfeited ≥ 0`, where *forfeited* is breakage
(decay, expiry, cancellation). It is enforced three times: by the immutable domain object, by
`CHECK (used_amount + forfeited_amount <= total_amount)` in PostgreSQL, and continuously verified
by the ledger reconciliation (`Σ ledger.amount == remaining`).

**Allocation lifecycle.**

```
ACTIVE    ── usage drains balance ──▶ DEPLETED ── top-up ──▶ ACTIVE
ACTIVE    ── suspend ──▶ SUSPENDED ── reactivate ──▶ ACTIVE
ACTIVE    ── decay drains balance ──▶ EXPIRED
ACTIVE | SUSPENDED | DEPLETED ── expires_at reached ──▶ EXPIRED   (terminal, remaining forfeited)
any non-terminal ── cancel ──▶ CANCELLED                          (terminal, remaining forfeited)
```

**Invoice lifecycle.** `DRAFT → ISSUED → PAID`, `ISSUED → OVERDUE → PAID`, and `VOID` from any
unpaid state. Transitions are methods on the immutable `Invoice`; illegal ones raise
`InvalidStateException` → HTTP 422 `invalid_state`.

---

## 3. Architecture

```mermaid
flowchart TB
    subgraph edge [Request path · stateless, horizontally scaled]
        sec[JWT resource server<br/>tenant from token · scopes]
        rl[Per-tenant rate limit<br/>Redis INCR, fail-open]
        ctl[Controllers<br/>validation · problem details]
        svc[Domain services<br/>coroutines, one tx per command]
    end
    subgraph data [State]
        pg[(PostgreSQL<br/>source of truth)]
        redis[(Redis<br/>cache only)]
    end
    subgraph async [Asynchronous]
        relay[Outbox relay]
        kafka[[Kafka topics + DLTs]]
        anomaly[Anomaly consumer]
        jobs[Decay / expiry / overdue / invoicing jobs]
    end
    sec --> rl --> ctl --> svc --> pg
    svc -.-> redis
    relay --> pg
    relay --> kafka --> anomaly --> pg
    jobs --> pg
```

The service is a **modular monolith**: one deployable, with bounded contexts in separate packages
(`meter`, `allocation`, `ledger`, `metering`, `rules`, `decay`, `billing`, `anomaly`, `outbox`,
`views`). Contexts interact through services or via domain events. This gives transactional
consistency where it matters (an event debit, its ledger entry and its outbox message are one
transaction) without the distributed-transaction cost of microservices. The contexts that are
natural extraction candidates later, such as anomaly detection, already communicate only through Kafka.

**Reactive stack.** Spring WebFlux + Kotlin coroutines + R2DBC keep threads free during I/O, so
a small number of threads serve a large number of concurrent ingestion requests. Code reads as
sequential `suspend` functions rather than operator chains.

---

## 4. Key decisions

### D1 — Pessimistic row lock per allocation for ingestion

Each event runs in one transaction that starts with `SELECT … FROM allocations WHERE id = ? FOR UPDATE`.

- **Why:** rule evaluation ("has this user used > 200k today?") and the debit must see the same
  state. Optimistic retries collapse under contention on hot allocations; a lock serialises
  exactly the writers that conflict and nobody else.
- **Belt and braces:** `UPDATE … WHERE version = ?` (optimistic check) plus the `CHECK` constraint.
- **Trade-off:** throughput *per allocation* is bounded by transaction latency (a few ms →
  hundreds of events/s per allocation). Throughput *across* allocations scales with instances
  and connections. For a single ultra-hot allocation see §8 (sharded sub-balances).
- **Rejected:** Redis `DECRBY` counters as the balance (fast, but a second source of truth that
  can diverge from the ledger on failure); serializable isolation (retries under load).

### D2 — Idempotency: database constraint as truth, Redis as accelerator

`usage_events` has `UNIQUE (tenant_id, idempotency_key)`. Inside the locked transaction the key
is looked up; the insert uses `ON CONFLICT DO NOTHING RETURNING id` to settle races between
requests that did not share a lock (e.g. same key, different allocation, different instance).
Accepted receipts are cached in Redis (`accrua:idem:{tenant}:{key}`, 24 h TTL) so most retries
never reach PostgreSQL.

- A **fingerprint** (SHA-256 of allocation, meter, end user, type, amount) is stored with the
  receipt; reusing a key for a different payload returns `422 idempotency_key_reused` rather than
  silently returning the old result. This is the same contract as Stripe's idempotency keys.
- Redis failures are swallowed (**fail-open**): an outage costs latency, not correctness.
- Rejections happen **before any write**, so a rejected event can be retried with the same key
  after the cause (e.g. low balance) is fixed.

### D3 — Append-only ledger with running balance

Every balance movement writes a `ledger_entries` row with a signed `amount` and the resulting
`balance_after`. A trigger raises on `UPDATE`/`DELETE`, so immutability is enforced by the
database rather than by code review. Corrections are new `ADJUSTMENT` entries, as in real accounting.

- `balance_after` lets an auditor verify any single entry without replaying history.
- `seq` (identity column) gives a total order for keyset pagination.
- `GET /allocations/{id}/reconciliation` recomputes `Σ amount` and compares it to the stored
  balance. Every integration test that mutates balances asserts it is balanced.
- **Rejected:** deriving the balance purely from events at read time (O(history) reads) and a
  separate snapshot table (another thing to keep consistent). The allocation row *is* the
  snapshot, kept in lock-step by the same transaction.

### D4 — Transactional outbox for events

Domain events are written to `outbox_events` in the same transaction as the state change. A relay
claims batches with `FOR UPDATE SKIP LOCKED`, publishes them to Kafka in creation order (keyed by
allocation, so per-allocation ordering holds per partition) and marks them published.

- **Why not publish directly to Kafka in the request?** If the commit succeeds and the publish
  fails (or vice versa) downstream systems disagree with the ledger. The outbox makes that
  impossible; the cost is at-least-once delivery and a little latency.
- On broker failure the batch stops at the first error (preserving order); `attempts` and
  `last_error` are recorded; `accrua_outbox_pending` and `OutboxBacklog` alert on it.
- Consumers are idempotent (the anomaly table has a per-day unique key); failures retry with
  exponential back-off and then go to `<topic>.DLT`.

### D5 — Explicit SQL over an ORM

Repositories use Spring's `DatabaseClient` with handwritten SQL.

- The critical operations (`FOR UPDATE`, `SKIP LOCKED`, `ON CONFLICT … RETURNING`, conditional
  versioned updates, `FILTER` aggregates, `ARRAY_AGG … ORDER BY`) are first-class instead of
  being fought through an abstraction.
- Avoids a classic Spring Data R2DBC trap: `save()` on an entity with a pre-assigned id issues an
  `UPDATE`, not an `INSERT`.
- Domain objects stay plain immutable Kotlin data classes with no persistence annotations.

### D6 — Rules evaluated in-process, synchronously, before the debit

Rules are loaded per event (indexed by tenant, filtered by scope), sorted by priority and
evaluated by a pure `RuleEngine`. Aggregates are requested lazily through a `UsageStats` port
and memoised, so a tenant with five daily-limit rules pays for one query. Evaluation stops at
the first `REJECT`; `FLAG` violations become receipt warnings. Windows are UTC calendar periods
containing the event's `occurred_at` (not its arrival), so late events count against the day they
belong to.

### D7 — Decay and expiry as idempotent, concurrent-safe batch jobs

The jobs claim due allocations with `FOR UPDATE SKIP LOCKED` in id order (keyset pagination),
one transaction per batch.

- Several instances can run the job at once without coordination (no leader election, no ShedLock).
- Allocations being debited at that moment are skipped and picked up on the next run.
- A crash loses at most one uncommitted batch.
- Decay that rounds to zero at 4 decimals is *not* persisted, so `last_decayed_at` is not
  advanced and fractional decay keeps accruing instead of being lost to rounding.
- Linear decay removes a fraction of the *grant* per day; exponential removes a fraction of the
  *remaining* balance per day (`remaining × (1 − (1 − r)^days)`).

### D8 — Billing is idempotent and exact

- Quantities are aggregated per meter in SQL using the meter's aggregation, then priced in Kotlin
  by the meter's pricing model (pure, unit-tested functions).
- `UNIQUE (tenant_id, sponsor_id, currency, period_start, period_end)` means re-running
  generation, whether manually, after a crash or from two instances, returns the existing invoice.
- Only closed periods (`period_end ≤ now`) can be billed; one invoice per currency.
- Money is `BigDecimal`/`NUMERIC`; line amounts keep 4 decimals and are rounded once to 2 decimals
  with banker's rounding on the invoice line, so totals always equal the sum of their lines.

### D9 — Anomaly detection off the hot path

A Kafka consumer analyses each `usage.recorded` event:

- **Daily spike:** z-score of today's total for the (allocation, end user) pair against a
  zero-filled daily history (≥ 7 days). With zero variance it falls back to a ratio test, so a
  flat-lining user who suddenly bursts is still caught.
- **Large event:** event amount ≥ 5× the mean of the allocation's last 100 events.
- Detection never adds ingestion latency and can be scaled or replaced independently. Results
  are deduplicated per (allocation, user, type, day) and published as `anomaly.detected`.

### D10 — Tenancy and authorization from the token only

The tenant id comes from a JWT claim (`tenant_id`), resolved by a custom argument resolver.
Every query filters by tenant; there is no API parameter or header that selects a tenant.
Cross-tenant ids therefore behave exactly like non-existent ids (404 / `allocation_not_found`),
which also avoids leaking existence. Scopes:

| Scope | Grants |
|---|---|
| `events:write` | Ingestion only (machine-to-machine clients) |
| `usage:read` | All `GET` endpoints |
| `admin` | All tenant-level management |
| `ops` | Cross-tenant background jobs (platform operators) |

Production validates tokens against the identity provider's JWKS (`issuer-uri`); HS256 with a
shared secret exists for local development and tests, and the `/dev/token` minting endpoint only
exists when explicitly enabled (the `local` profile).

---

## 5. Failure modes

| Scenario | Behaviour |
|---|---|
| Client retries after a timeout | Same key → `200 DUPLICATE` with the original event id; nothing debited twice. |
| Two instances receive the same event concurrently | Both lock the allocation; the second sees the first's row → duplicate. Different allocations → unique constraint decides. |
| Redis down | Idempotency cache and rate limiter fail open; PostgreSQL still guarantees exactly-once. |
| Kafka down | Requests unaffected; outbox grows; relay retries; alert on backlog; order preserved. |
| Consumer throws on a message | Exponential back-off retries, then the message moves to `.DLT`; the partition is not blocked. |
| Instance crashes mid-request | Transaction rolls back atomically: no event without debit, no debit without ledger/outbox. |
| Instance crashes mid-job | Uncommitted batch rolls back; locks released; next run (any instance) resumes. |
| Concurrent admin change and debit | Row lock serialises them; version check catches anything that bypasses the lock (→ 409). |
| Bug writes an inconsistent balance | `CHECK` constraint rejects overdraft; reconciliation endpoint exposes drift; ledger cannot be edited to hide it. |
| Late events (up to 7 days, configurable) | Accepted, counted in the correct day/month for rules and in the correct billing period. |
| Noisy tenant | Per-tenant rate limit (429 + `Retry-After`) protects the shared database. |

---

## 6. Performance and scalability

- **Per event:** about 6–8 indexed statements in one transaction; rules add one aggregate
  query per distinct window. All usage queries hit `(allocation_id, occurred_at)` or
  `(tenant_id, end_user_id, occurred_at)` indexes.
- **Horizontal:** API instances are stateless; jobs and the relay are safe with N instances;
  Kafka partitions keyed by allocation allow consumer scale-out with per-allocation ordering.
- **Batch ingestion** amortises HTTP overhead (≤ 1000 events, each its own transaction so one bad
  event does not fail the batch).
- **Connection pool** (R2DBC) is sized independently of request concurrency; back-pressure
  comes from the pool's acquire timeout.

### Scaling further (deliberately not built yet)

| Pressure | Next step |
|---|---|
| Very hot single allocation | Split into N sub-balances (lock striping) and debit a random shard; rebalance periodically. |
| `usage_events` volume | Monthly range partitioning on `occurred_at` (the key is already in every query); archive old partitions to object storage. |
| Read load on views | Pre-aggregated daily rollups maintained by a Kafka consumer (CQRS read model). |
| Billing at scale | Shard the monthly invoicing job by tenant hash. |
| Multi-region | Region-pinned tenants (home region per tenant) rather than multi-master writes. |

---

## 7. Observability

- **Metrics (Micrometer → Prometheus):** ingestion rate and outcome by reason, ingestion latency
  histogram, units consumed per meter, outbox pending/published/failures, breakage units by kind,
  anomalies by type/severity, invoices generated, throttled requests; plus JVM, HTTP, R2DBC pool
  and Kafka client metrics.
- **Alerts** (`monitoring/alerts.yml`): instance down, p99 latency, rejection ratio, outbox
  backlog and publish failures, high-severity anomalies, throttling.
- **Dashboard:** provisioned Grafana dashboard `Accrua overview`.
- **Errors:** RFC 9457 problem details with stable `code`s; unexpected errors are logged once
  with stack trace and returned as an opaque `internal_error`.
- **Tracing hooks:** `X-Request-Id` is accepted or generated and echoed on every response.
- **Logs:** human-readable locally, JSON (logstash encoder) in `prod`.
- **Health:** liveness/readiness probes; Redis is excluded from readiness because it is optional.

---

## 8. Testing strategy

| Layer | Tooling | What it proves |
|---|---|---|
| Domain unit tests | JUnit 5, Kotest assertions | Pricing maths (parameterised edge cases), allocation state machine, decay formulas, rule semantics and short-circuiting, anomaly statistics, invoice transitions |
| Component tests | MockK | Rate limiter behaviour including fail-open |
| Integration tests | Testcontainers (PostgreSQL 16, Redis 7, Kafka), real HTTP, real signed JWTs | Full request paths, SQL correctness, constraints and triggers, concurrency guarantees, Kafka pipeline, authorization matrix, tenant isolation |
| Coverage gate | JaCoCo (unit + integration merged) | `mvn verify` fails below the configured line coverage |

Integration tests use a random tenant per test instead of truncating tables, which makes
them independent of execution order and exercises tenant isolation on every query.

CI (GitHub Actions) runs the full `verify` on every push and pull request, publishes test and
coverage reports, then builds the Docker image and smoke-tests the composed stack (health, dev
token, authenticated API call).

---

## 9. Security checklist

- Stateless JWT authentication; signature, expiry and (in production) issuer validated.
- Tenant isolation by construction (D10); no tenant-selecting input exists.
- Least-privilege scopes; cross-tenant operations need a separate `ops` scope.
- Input validation at the edge (Bean Validation) and invariants in the domain.
- Parameterised SQL everywhere; the only interpolated identifier is chosen from a fixed whitelist.
- Container runs as a non-root user on a JRE-only image; secrets come from the environment.
- Dependabot keeps Maven, Docker and Actions dependencies current.

---

## 10. Future work

Plan/price versioning with effective dates and proration; credit notes; webhooks with signed
payloads for external consumers; customer-facing usage export (CSV/Parquet); a Kafka-based
ingestion endpoint for very high-volume producers; OpenTelemetry trace export; partitioning
and rollups from §6.
