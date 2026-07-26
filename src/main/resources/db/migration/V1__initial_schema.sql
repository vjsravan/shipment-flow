-- Shipments moving through customs.
CREATE TABLE shipments (
    id             UUID PRIMARY KEY,
    awb            VARCHAR(32)    NOT NULL UNIQUE,
    origin         VARCHAR(8)     NOT NULL,
    destination    VARCHAR(8)     NOT NULL,
    declared_value NUMERIC(12, 2) NOT NULL,
    currency       VARCHAR(3)     NOT NULL,
    status         VARCHAR(16)    NOT NULL,
    reason_code    VARCHAR(32),
    created_at     TIMESTAMPTZ    NOT NULL,
    updated_at     TIMESTAMPTZ    NOT NULL,
    version        BIGINT         NOT NULL DEFAULT 0
);

-- Status is the hot filter for the operator dashboard.
CREATE INDEX idx_shipments_status ON shipments (status, created_at DESC);

-- The idempotency ledger. Durable on purpose: redelivery happens after a crash or a
-- rebalance, exactly when an in-memory dedupe cache is empty and therefore useless.
CREATE TABLE processed_events (
    event_id     UUID PRIMARY KEY,
    shipment_id  UUID        NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX idx_processed_events_shipment ON processed_events (shipment_id);

-- Events that exhausted their retries, kept queryable so an operator can work through
-- them. A DLT topic nobody reads is a slower way to lose data.
CREATE TABLE dead_letters (
    event_id   UUID PRIMARY KEY,
    awb        VARCHAR(32) NOT NULL,
    event_type VARCHAR(64) NOT NULL,
    payload    TEXT,
    reason     TEXT,
    failed_at  TIMESTAMPTZ NOT NULL
);

CREATE INDEX idx_dead_letters_failed_at ON dead_letters (failed_at DESC);
