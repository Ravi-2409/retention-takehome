-- SOURCE OF TRUTH ----------------------------------------------------------------
-- One row per HTTP request, exactly as received. BYTEA, not JSONB: some bodies are not
-- JSON, or not even valid text, and those have to be recorded too.
-- raw_id defines arrival order, and so decides which delivery of an event_id was "first".
CREATE TABLE IF NOT EXISTS raw_deliveries (
    raw_id      BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    received_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    body        BYTEA NOT NULL
);

CREATE OR REPLACE FUNCTION forbid_raw_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'raw_deliveries is append-only (% refused)', TG_OP;
END $$;

CREATE OR REPLACE TRIGGER raw_append_only
    BEFORE UPDATE OR DELETE OR TRUNCATE ON raw_deliveries
    FOR EACH STATEMENT EXECUTE FUNCTION forbid_raw_change();

-- DERIVED: everything below is rebuilt from raw_deliveries by `derive` ------------
-- What became of every single delivery. Nothing is dropped without a row here.
CREATE TABLE IF NOT EXISTS delivery_outcomes (
    raw_id   BIGINT PRIMARY KEY,
    outcome  TEXT NOT NULL CHECK (outcome IN ('accepted', 'duplicate', 'conflicting_duplicate', 'malformed')),
    event_id TEXT,
    reason   TEXT,
    CHECK ((outcome = 'malformed') = (reason IS NOT NULL))
);

-- Valid events, one row per event_id (first valid delivery wins).
CREATE TABLE IF NOT EXISTS events (
    event_id    TEXT PRIMARY KEY,
    raw_id      BIGINT NOT NULL UNIQUE,
    brand_id    TEXT NOT NULL,
    customer_id TEXT NOT NULL,
    type        TEXT NOT NULL CHECK (type IN ('order_placed', 'order_refunded')),
    occurred_at TIMESTAMPTZ NOT NULL,
    order_id    TEXT NOT NULL,
    amount      BIGINT NOT NULL CHECK (amount >= 0)
);
CREATE INDEX IF NOT EXISTS events_order ON events (brand_id, order_id, type);

-- A refund counts once its order has arrived. DISTINCT ON keeps one order row per
-- order_id, so a refund can never be multiplied by the join.
CREATE OR REPLACE VIEW counted_refunds AS
SELECT r.event_id, r.brand_id, o.customer_id, r.order_id, r.occurred_at, r.amount
FROM events r
JOIN (SELECT DISTINCT ON (brand_id, order_id) brand_id, order_id, customer_id
      FROM events WHERE type = 'order_placed'
      ORDER BY brand_id, order_id, raw_id) o USING (brand_id, order_id)
WHERE r.type = 'order_refunded';

-- Refunds still waiting for their order. At the end of the stream these are orphans.
CREATE OR REPLACE VIEW pending_refunds AS
SELECT r.* FROM events r
WHERE r.type = 'order_refunded'
  AND NOT EXISTS (SELECT 1 FROM counted_refunds c WHERE c.event_id = r.event_id);

CREATE TABLE IF NOT EXISTS customer_summary (
    brand_id       TEXT NOT NULL,
    customer_id    TEXT NOT NULL,
    first_order_at TIMESTAMPTZ NOT NULL,
    last_order_at  TIMESTAMPTZ NOT NULL,
    order_count    BIGINT NOT NULL,
    gross_revenue  BIGINT NOT NULL,
    refund_amount  BIGINT NOT NULL,
    net_revenue    BIGINT NOT NULL,
    PRIMARY KEY (brand_id, customer_id)
);

-- day is the UTC calendar day of occurred_at. A refund lands on the day of the refund,
-- not of the order, so a day can have refunds and no orders (net revenue below zero).
CREATE TABLE IF NOT EXISTS brand_daily (
    brand_id      TEXT NOT NULL,
    day           DATE NOT NULL,
    orders        BIGINT NOT NULL,
    gross_revenue BIGINT NOT NULL,
    refund_amount BIGINT NOT NULL,
    net_revenue   BIGINT NOT NULL,
    PRIMARY KEY (brand_id, day)
);

CREATE TABLE IF NOT EXISTS derive_runs (
    run_id         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    finished_at    TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    raw_deliveries BIGINT NOT NULL   -- how many raw rows this run saw; reconcile uses it to spot staleness
);
