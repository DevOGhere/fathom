-- Fathom — TimescaleDB storage tier (Phase 0 Day 4)
-- Fully idempotent (2x-apply safe per L3 spec): IF NOT EXISTS / if_not_exists / OR REPLACE.
--
-- OHLCV: continuous aggregates ONLY (Oji decision, Day 4). The plain ohlcv_1m/5m
-- tables from the master-plan draft are intentionally dropped — bars are computed
-- in-DB from raw trades, always consistent, zero producer work. The OHLCVBar proto
-- message stays in the schema but is unused for now. Refresh policies = Phase 1
-- (no data to refresh in Phase 0).
--
-- Late data: Solution B (audit MSG_012) — is_late_arrival flag + *_clean views,
-- single linear ingest path, no quarantine table.

CREATE EXTENSION IF NOT EXISTS timescaledb;

-- ── Raw trades ────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS trades (
    event_ts        TIMESTAMPTZ NOT NULL,
    venue           TEXT        NOT NULL,
    symbol          TEXT        NOT NULL,
    trade_id        BIGINT,
    price           DOUBLE PRECISION NOT NULL,
    quantity        DOUBLE PRECISION NOT NULL,
    is_buyer_maker  BOOLEAN,
    is_late_arrival BOOLEAN     NOT NULL DEFAULT false,
    recv_ts_ns      BIGINT,
    store_ts_ns     BIGINT,
    latency_us      BIGINT GENERATED ALWAYS AS
                    ((store_ts_ns - recv_ts_ns) / 1000) STORED  -- ingest latency, queryable
);
SELECT create_hypertable('trades', 'event_ts', if_not_exists => true);
-- Idempotent backfill for an already-created table (CREATE IF NOT EXISTS skips existing).
ALTER TABLE trades ADD COLUMN IF NOT EXISTS latency_us BIGINT
    GENERATED ALWAYS AS ((store_ts_ns - recv_ts_ns) / 1000) STORED;
CREATE INDEX IF NOT EXISTS trades_venue_symbol_ts_idx
    ON trades (venue, symbol, event_ts DESC);

CREATE OR REPLACE VIEW trades_clean AS
    SELECT * FROM trades WHERE is_late_arrival = false;

-- ── OHLCV continuous aggregates (computed from trades) ──────────────────────
CREATE MATERIALIZED VIEW IF NOT EXISTS ohlcv_1m_cagg
WITH (timescaledb.continuous) AS
SELECT
    time_bucket('1 minute', event_ts) AS bar_open_ts,
    venue, symbol,
    first(price, event_ts) AS open,
    max(price)             AS high,
    min(price)             AS low,
    last(price, event_ts)  AS close,
    sum(quantity)          AS volume,
    count(*)               AS trade_count
FROM trades
GROUP BY 1, 2, 3
WITH NO DATA;

CREATE MATERIALIZED VIEW IF NOT EXISTS ohlcv_5m_cagg
WITH (timescaledb.continuous) AS
SELECT
    time_bucket('5 minutes', event_ts) AS bar_open_ts,
    venue, symbol,
    first(price, event_ts) AS open,
    max(price)             AS high,
    min(price)             AS low,
    last(price, event_ts)  AS close,
    sum(quantity)          AS volume,
    count(*)               AS trade_count
FROM trades
GROUP BY 1, 2, 3
WITH NO DATA;

-- ── Derived microstructure features ─────────────────────────────────────────
CREATE TABLE IF NOT EXISTS derived_features (
    derived_at       TIMESTAMPTZ NOT NULL,
    venue            TEXT        NOT NULL,
    symbol           TEXT        NOT NULL,
    mid_price        DOUBLE PRECISION,
    microprice       DOUBLE PRECISION,
    obi_top1         DOUBLE PRECISION,
    obi_top5         DOUBLE PRECISION,
    effective_spread DOUBLE PRECISION,
    best_bid         DOUBLE PRECISION,
    best_ask         DOUBLE PRECISION,
    best_bid_qty     DOUBLE PRECISION,
    best_ask_qty     DOUBLE PRECISION,
    is_late_arrival  BOOLEAN     NOT NULL DEFAULT false,
    recv_ts_ns       BIGINT,
    store_ts_ns      BIGINT,
    latency_us       BIGINT GENERATED ALWAYS AS
                     ((store_ts_ns - recv_ts_ns) / 1000) STORED
);
SELECT create_hypertable('derived_features', 'derived_at', if_not_exists => true);

ALTER TABLE derived_features ADD COLUMN IF NOT EXISTS latency_us BIGINT
    GENERATED ALWAYS AS ((store_ts_ns - recv_ts_ns) / 1000) STORED;

CREATE OR REPLACE VIEW derived_features_clean AS
    SELECT * FROM derived_features WHERE is_late_arrival = false;
