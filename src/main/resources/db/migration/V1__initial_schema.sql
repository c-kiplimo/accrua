-- =============================================================================
-- Accrua schema v1
--
-- Design notes
--  * Every table is tenant scoped (tenant_id) and every query filters on it.
--  * Monetary/unit amounts are NUMERIC(20,4): exact decimal arithmetic, never floats.
--  * Balance invariants are enforced by CHECK constraints, not only by code.
--  * ledger_entries is append-only: a trigger rejects UPDATE and DELETE.
--  * outbox_events implements the transactional outbox pattern so that a state
--    change and the event announcing it commit (or roll back) atomically.
-- =============================================================================

-- -----------------------------------------------------------------------------
-- Meters: what is measured and how it is priced
-- -----------------------------------------------------------------------------
CREATE TABLE meters (
    id           UUID PRIMARY KEY,
    tenant_id    VARCHAR(64)  NOT NULL,
    code         VARCHAR(100) NOT NULL,
    name         VARCHAR(255) NOT NULL,
    description  TEXT,
    unit         VARCHAR(50)  NOT NULL,
    aggregation  VARCHAR(20)  NOT NULL,
    pricing      JSONB        NOT NULL,
    currency     CHAR(3)      NOT NULL,
    active       BOOLEAN      NOT NULL DEFAULT TRUE,
    created_at   TIMESTAMPTZ  NOT NULL,
    updated_at   TIMESTAMPTZ  NOT NULL,
    CONSTRAINT meters_code_unique UNIQUE (tenant_id, code),
    CONSTRAINT meters_aggregation_valid CHECK (aggregation IN ('SUM', 'COUNT', 'MAX', 'AVERAGE', 'LATEST'))
);

-- -----------------------------------------------------------------------------
-- Allocations: a balance of units a provider grants to a sponsor
-- remaining = total_amount - used_amount - forfeited_amount
-- -----------------------------------------------------------------------------
CREATE TABLE allocations (
    id                UUID PRIMARY KEY,
    tenant_id         VARCHAR(64)    NOT NULL,
    sponsor_id        VARCHAR(255)   NOT NULL,
    provider_id       VARCHAR(255)   NOT NULL,
    meter_id          UUID           NOT NULL REFERENCES meters (id),
    total_amount      NUMERIC(20, 4) NOT NULL,
    used_amount       NUMERIC(20, 4) NOT NULL DEFAULT 0,
    forfeited_amount  NUMERIC(20, 4) NOT NULL DEFAULT 0,
    status            VARCHAR(20)    NOT NULL,
    decay_type        VARCHAR(20)    NOT NULL DEFAULT 'NONE',
    decay_rate        NUMERIC(10, 6) NOT NULL DEFAULT 0,
    last_decayed_at   TIMESTAMPTZ    NOT NULL,
    expires_at        TIMESTAMPTZ,
    metadata          JSONB          NOT NULL DEFAULT '{}'::jsonb,
    created_at        TIMESTAMPTZ    NOT NULL,
    updated_at        TIMESTAMPTZ    NOT NULL,
    version           BIGINT         NOT NULL DEFAULT 0,
    CONSTRAINT allocations_amounts_non_negative CHECK (total_amount >= 0 AND used_amount >= 0 AND forfeited_amount >= 0),
    CONSTRAINT allocations_no_overdraft CHECK (used_amount + forfeited_amount <= total_amount),
    CONSTRAINT allocations_status_valid CHECK (status IN ('ACTIVE', 'DEPLETED', 'EXPIRED', 'SUSPENDED', 'CANCELLED')),
    CONSTRAINT allocations_decay_valid CHECK (decay_type IN ('NONE', 'LINEAR', 'EXPONENTIAL') AND decay_rate >= 0 AND decay_rate <= 1)
);

CREATE INDEX idx_allocations_tenant_sponsor ON allocations (tenant_id, sponsor_id);
CREATE INDEX idx_allocations_tenant_provider ON allocations (tenant_id, provider_id);
CREATE INDEX idx_allocations_decay_due ON allocations (last_decayed_at) WHERE status = 'ACTIVE' AND decay_type <> 'NONE';
CREATE INDEX idx_allocations_expiry_due ON allocations (expires_at) WHERE status IN ('ACTIVE', 'SUSPENDED', 'DEPLETED') AND expires_at IS NOT NULL;

-- -----------------------------------------------------------------------------
-- Usage events: immutable consumption facts. (tenant_id, idempotency_key) is the
-- source of truth for exactly-once ingestion.
-- -----------------------------------------------------------------------------
CREATE TABLE usage_events (
    id               UUID PRIMARY KEY,
    tenant_id        VARCHAR(64)    NOT NULL,
    allocation_id    UUID           NOT NULL REFERENCES allocations (id),
    meter_id         UUID           NOT NULL REFERENCES meters (id),
    end_user_id      VARCHAR(255)   NOT NULL,
    event_type       VARCHAR(100)   NOT NULL,
    amount           NUMERIC(20, 4) NOT NULL,
    occurred_at      TIMESTAMPTZ    NOT NULL,
    received_at      TIMESTAMPTZ    NOT NULL,
    idempotency_key  VARCHAR(255)   NOT NULL,
    metadata         JSONB          NOT NULL DEFAULT '{}'::jsonb,
    CONSTRAINT usage_events_idempotency_unique UNIQUE (tenant_id, idempotency_key),
    CONSTRAINT usage_events_amount_positive CHECK (amount > 0)
);

CREATE INDEX idx_usage_events_allocation_time ON usage_events (allocation_id, occurred_at DESC);
CREATE INDEX idx_usage_events_end_user_time ON usage_events (tenant_id, end_user_id, occurred_at DESC);
CREATE INDEX idx_usage_events_meter_time ON usage_events (tenant_id, meter_id, occurred_at);

-- -----------------------------------------------------------------------------
-- Ledger: append-only record of every balance movement.
-- Invariant: SUM(amount) per allocation == allocation remaining balance.
-- -----------------------------------------------------------------------------
CREATE TABLE ledger_entries (
    id             UUID PRIMARY KEY,
    seq            BIGINT GENERATED ALWAYS AS IDENTITY,
    tenant_id      VARCHAR(64)    NOT NULL,
    allocation_id  UUID           NOT NULL REFERENCES allocations (id),
    entry_type     VARCHAR(20)    NOT NULL,
    amount         NUMERIC(20, 4) NOT NULL,
    balance_after  NUMERIC(20, 4) NOT NULL,
    reference_id   UUID,
    description    VARCHAR(500),
    sponsor_id     VARCHAR(255)   NOT NULL,
    provider_id    VARCHAR(255)   NOT NULL,
    end_user_id    VARCHAR(255),
    created_at     TIMESTAMPTZ    NOT NULL,
    CONSTRAINT ledger_entry_type_valid CHECK (entry_type IN ('ALLOCATION', 'USAGE', 'DECAY', 'EXPIRATION', 'CANCELLATION', 'ADJUSTMENT')),
    CONSTRAINT ledger_balance_non_negative CHECK (balance_after >= 0)
);

CREATE INDEX idx_ledger_allocation_seq ON ledger_entries (allocation_id, seq);
CREATE INDEX idx_ledger_tenant_time ON ledger_entries (tenant_id, created_at DESC);

CREATE FUNCTION ledger_entries_append_only() RETURNS TRIGGER AS
$$
BEGIN
    RAISE EXCEPTION 'ledger_entries is append-only (% rejected)', TG_OP;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_ledger_entries_append_only
    BEFORE UPDATE OR DELETE ON ledger_entries
    FOR EACH ROW EXECUTE FUNCTION ledger_entries_append_only();

-- -----------------------------------------------------------------------------
-- Usage rules: dynamic consumption policies evaluated on every event
-- -----------------------------------------------------------------------------
CREATE TABLE usage_rules (
    id                   UUID PRIMARY KEY,
    tenant_id            VARCHAR(64)    NOT NULL,
    name                 VARCHAR(255)   NOT NULL,
    rule_type            VARCHAR(50)    NOT NULL,
    threshold            NUMERIC(20, 4) NOT NULL,
    action               VARCHAR(20)    NOT NULL,
    priority             INT            NOT NULL DEFAULT 100,
    scope_allocation_id  UUID REFERENCES allocations (id),
    scope_meter_id       UUID REFERENCES meters (id),
    active               BOOLEAN        NOT NULL DEFAULT TRUE,
    created_at           TIMESTAMPTZ    NOT NULL,
    CONSTRAINT usage_rules_action_valid CHECK (action IN ('REJECT', 'FLAG')),
    CONSTRAINT usage_rules_threshold_positive CHECK (threshold > 0)
);

CREATE INDEX idx_usage_rules_tenant_active ON usage_rules (tenant_id, priority) WHERE active;

-- -----------------------------------------------------------------------------
-- Invoices: settlement of consumption per sponsor, billing period and currency
-- -----------------------------------------------------------------------------
CREATE TABLE invoices (
    id                 UUID PRIMARY KEY,
    tenant_id          VARCHAR(64)    NOT NULL,
    number             VARCHAR(64)    NOT NULL,
    sponsor_id         VARCHAR(255)   NOT NULL,
    currency           CHAR(3)        NOT NULL,
    period_start       TIMESTAMPTZ    NOT NULL,
    period_end         TIMESTAMPTZ    NOT NULL,
    total_amount       NUMERIC(20, 2) NOT NULL,
    status             VARCHAR(20)    NOT NULL,
    issued_at          TIMESTAMPTZ,
    due_at             TIMESTAMPTZ,
    paid_at            TIMESTAMPTZ,
    payment_reference  VARCHAR(255),
    created_at         TIMESTAMPTZ    NOT NULL,
    updated_at         TIMESTAMPTZ    NOT NULL,
    CONSTRAINT invoices_number_unique UNIQUE (tenant_id, number),
    CONSTRAINT invoices_period_unique UNIQUE (tenant_id, sponsor_id, currency, period_start, period_end),
    CONSTRAINT invoices_period_valid CHECK (period_end > period_start),
    CONSTRAINT invoices_total_non_negative CHECK (total_amount >= 0),
    CONSTRAINT invoices_status_valid CHECK (status IN ('DRAFT', 'ISSUED', 'PAID', 'OVERDUE', 'VOID'))
);

CREATE INDEX idx_invoices_tenant_sponsor ON invoices (tenant_id, sponsor_id, period_start DESC);
CREATE INDEX idx_invoices_overdue_due ON invoices (due_at) WHERE status = 'ISSUED';

CREATE TABLE invoice_line_items (
    id           UUID PRIMARY KEY,
    invoice_id   UUID           NOT NULL REFERENCES invoices (id) ON DELETE CASCADE,
    meter_id     UUID           NOT NULL REFERENCES meters (id),
    meter_code   VARCHAR(100)   NOT NULL,
    description  VARCHAR(500)   NOT NULL,
    quantity     NUMERIC(20, 4) NOT NULL,
    amount       NUMERIC(20, 2) NOT NULL,
    breakdown    JSONB          NOT NULL DEFAULT '[]'::jsonb,
    position     INT            NOT NULL
);

CREATE INDEX idx_invoice_line_items_invoice ON invoice_line_items (invoice_id, position);

-- -----------------------------------------------------------------------------
-- Anomalies: statistically unusual consumption, deduplicated per day
-- -----------------------------------------------------------------------------
CREATE TABLE anomalies (
    id              UUID PRIMARY KEY,
    tenant_id       VARCHAR(64)    NOT NULL,
    allocation_id   UUID           NOT NULL REFERENCES allocations (id),
    end_user_id     VARCHAR(255)   NOT NULL,
    anomaly_type    VARCHAR(50)    NOT NULL,
    severity        VARCHAR(20)    NOT NULL,
    observed_value  NUMERIC(20, 4) NOT NULL,
    baseline_value  NUMERIC(20, 4) NOT NULL,
    score           NUMERIC(12, 4) NOT NULL,
    detected_on     DATE           NOT NULL,
    event_id        UUID           NOT NULL,
    created_at      TIMESTAMPTZ    NOT NULL,
    CONSTRAINT anomalies_dedup UNIQUE (tenant_id, allocation_id, end_user_id, anomaly_type, detected_on)
);

CREATE INDEX idx_anomalies_tenant_time ON anomalies (tenant_id, created_at DESC);

-- -----------------------------------------------------------------------------
-- Transactional outbox: domain events awaiting publication to Kafka
-- -----------------------------------------------------------------------------
CREATE TABLE outbox_events (
    id              UUID PRIMARY KEY,
    tenant_id       VARCHAR(64)  NOT NULL,
    aggregate_type  VARCHAR(50)  NOT NULL,
    aggregate_id    UUID         NOT NULL,
    event_type      VARCHAR(100) NOT NULL,
    topic           VARCHAR(255) NOT NULL,
    message_key     VARCHAR(255) NOT NULL,
    payload         JSONB        NOT NULL,
    created_at      TIMESTAMPTZ  NOT NULL,
    published_at    TIMESTAMPTZ,
    attempts        INT          NOT NULL DEFAULT 0,
    last_error      TEXT
);

CREATE INDEX idx_outbox_pending ON outbox_events (created_at) WHERE published_at IS NULL;
