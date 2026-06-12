-- Fathom — ClickHouse analytics tier (Phase 0 Day 4)
-- Fully idempotent (2x-apply safe per L3 spec): IF NOT EXISTS everywhere.
-- DateTime64(9,'UTC') = nanosecond precision (locked master plan).
-- Late data: Solution B (audit MSG_012) — is_late_arrival flag + *_clean views,
-- single linear append path (no quarantine table = no double-buffer / "too many parts").

CREATE DATABASE IF NOT EXISTS fathom;

-- ── Trades (ReplacingMergeTree dedups on the ORDER BY key) ───────────────────
CREATE TABLE IF NOT EXISTS fathom.trades (
    event_ts        DateTime64(9, 'UTC'),
    venue           LowCardinality(String),
    symbol          LowCardinality(String),
    trade_id        Int64,
    price           Float64,
    quantity        Float64,
    is_buyer_maker  Bool,
    is_late_arrival Bool DEFAULT false,
    recv_ts_ns      Int64,
    store_ts_ns     Int64,
    latency_us      Int64 MATERIALIZED intDiv(store_ts_ns - recv_ts_ns, 1000)  -- ingest latency
) ENGINE = ReplacingMergeTree()
PARTITION BY toYYYYMMDD(event_ts)
ORDER BY (venue, symbol, event_ts, trade_id);
-- Idempotent backfill for an already-created table.
ALTER TABLE fathom.trades ADD COLUMN IF NOT EXISTS latency_us Int64
    MATERIALIZED intDiv(store_ts_ns - recv_ts_ns, 1000);

CREATE VIEW IF NOT EXISTS fathom.trades_clean AS
    SELECT * FROM fathom.trades WHERE is_late_arrival = false;

-- ── Derived features (MergeTree — append-only, fast aggregation) ─────────────
CREATE TABLE IF NOT EXISTS fathom.derived_features (
    derived_at       DateTime64(9, 'UTC'),
    venue            LowCardinality(String),
    symbol           LowCardinality(String),
    mid_price        Float64,
    microprice       Float64,
    obi_top1         Float64,
    obi_top5         Float64,
    effective_spread Nullable(Float64),
    best_bid         Float64,
    best_ask         Float64,
    best_bid_qty     Float64,
    best_ask_qty     Float64,
    is_late_arrival  Bool DEFAULT false,
    recv_ts_ns       Int64,
    store_ts_ns      Int64,
    latency_us       Int64 MATERIALIZED intDiv(store_ts_ns - recv_ts_ns, 1000)  -- derive→store latency
) ENGINE = MergeTree()
PARTITION BY toYYYYMMDD(derived_at)
ORDER BY (venue, symbol, derived_at);
-- Idempotent backfill for an already-created table.
ALTER TABLE fathom.derived_features ADD COLUMN IF NOT EXISTS latency_us Int64
    MATERIALIZED intDiv(store_ts_ns - recv_ts_ns, 1000);

CREATE VIEW IF NOT EXISTS fathom.derived_features_clean AS
    SELECT * FROM fathom.derived_features WHERE is_late_arrival = false;
