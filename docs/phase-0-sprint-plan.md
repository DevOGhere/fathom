# Phase 0 — Foundations: Sprint Plan

Goal: data in hand, environment proven, schema locked. Target: 3-4 days.

DoD (from master plan): `protoc` compiles cleanly, schema registered in Redpanda Schema Registry, `docker compose up` brings up the full stack, manual Binance WS connection logs 5 minutes of L2 data to file.

This is the execution checklist for Fable. Follow it day by day — don't skip ahead or re-derive stack decisions, those are locked (see vault master plan).

---

## Day 1 — Docker Compose skeleton

**Goal:** full local stack comes up clean with `docker compose up`.

- [ ] Create `docker-compose.yml` with services: `redpanda`, `redpanda-console`, `timescaledb`, `clickhouse`
  - Redpanda: single-node, `--smp=1 --memory=1G` (Mac-safe), schema registry enabled (built-in)
  - Redpanda Console: port 8080
  - TimescaleDB: `timescale/timescaledb:latest-pg16`, port 5432
  - ClickHouse: official image, ports 8123 (HTTP) + 9000 (native)
- [ ] Add `.env` for credentials (DB user/pass, etc.) + `.env.example` checked into git
- [ ] Verify: `docker compose up -d` → all 4 containers healthy, Redpanda Console reachable at `localhost:8080`, can `psql` into TimescaleDB and connect to ClickHouse client

**Acceptance:** `docker compose up` brings up the full stack with no errors, all services pass health checks.

---

## Day 2 — Live data + replay sources

**Goal:** prove access to all three data sources before writing any pipeline code.

- [ ] Write a throwaway script (`scripts/probe_binance.py`) that connects to `wss://stream.binance.com:9443/ws/btcusdt@depth20` and `btcusdt@trade`, logs raw JSON messages to `data/raw/binance_sample.jsonl` for 5+ minutes
- [ ] Inspect the logged messages — document field names, update IDs, message cadence in `docs/data-formats.md`
- [ ] Add `tardis-machine` service to `docker-compose.yml`, port 8000
- [ ] Verify Tardis replay: pull 1 day of Binance BTC/USDT L2 data via tardis-machine, confirm normalised schema matches live Binance format
- [ ] Sign up for Databento (free $125 credit), download a 1-week ES MBP-10 sample, inspect schema, document in `docs/data-formats.md`

**Acceptance:** `data/raw/binance_sample.jsonl` has 5+ minutes of live L2 data, Tardis replay confirmed working, Databento ES sample downloaded and inspected.

---

## Day 3 — Protobuf schema

**Goal:** schema frozen, compiles, registered.

- [ ] Create `proto/marketdata.proto` with messages: `Trade`, `PriceLevel`, `OrderBookSnapshot`, `OrderBookDelta`, `DerivedFeatures`, `OHLCVBar` (full schema is in the vault master plan — copy verbatim, don't redesign)
- [ ] Compile with `protoc` (Python output) — verify it generates clean `_pb2.py` files
- [ ] Write a quick round-trip test: serialize a sample message → bytes → deserialize → assert equality
- [ ] Register the schema in Redpanda's built-in Schema Registry (via `redpanda-console` or `rpk`)

**Acceptance:** `protoc` compiles with zero warnings, round-trip test passes, schema visible in Schema Registry UI.

---

## Day 4 — Storage DDL + final DoD check

**Goal:** TimescaleDB + ClickHouse ready to receive data; full Phase 0 DoD verified.

- [ ] Create `sql/timescaledb_init.sql` — hypertables for `trades`, `ohlcv_1m`/`ohlcv_5m` continuous aggregates, `derived_features` (DDL is in the master plan — copy verbatim)
- [ ] Create `sql/clickhouse_init.sql` — `trades` (ReplacingMergeTree) + `derived_features` (MergeTree) tables
- [ ] Wire init scripts into `docker-compose.yml` (mount as init volumes or run via init container)
- [ ] Full DoD pass:
  - [ ] `docker compose up` brings up everything clean
  - [ ] `protoc` compiles, schema registered
  - [ ] Binance WS manual connection logs 5 min of L2 data
  - [ ] TimescaleDB + ClickHouse tables exist and are queryable

**Acceptance:** All Phase 0 DoD items checked. Commit + tag `phase-0-complete`. Ready for Phase 1 (live streaming ingestion).

---

## Repo structure (target by end of Phase 0)

```
fathom/
├── docker-compose.yml
├── .env.example
├── proto/
│   └── marketdata.proto
├── sql/
│   ├── timescaledb_init.sql
│   └── clickhouse_init.sql
├── scripts/
│   └── probe_binance.py
├── data/
│   └── raw/
│       └── binance_sample.jsonl
├── docs/
│   ├── phase-0-sprint-plan.md
│   └── data-formats.md
└── README.md
```

## Reminders for Fable

- All stack decisions are locked — Redpanda not Kafka, TimescaleDB+ClickHouse not Delta Lake, Protobuf not Avro, plain Python consumers not Faust/Flink. Don't re-litigate.
- Out of scope for Phase 0 (and all phases): trading strategies, Kubernetes, cloud deployment, ML models, custom UI.
- Full architecture, schemas, and rationale: vault note `Projects/Fathom — Kafka Market Data Pipeline.md`.
