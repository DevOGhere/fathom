# Fathom

Real-time market-data pipeline: WebSocket tick capture → Redpanda → order-book
reconstruction → derived features → dual columnar stores, with lossless
historical replay through the same code path. Built test-first, gate-reviewed,
and benchmarked on live crypto feeds plus institutional CME data.

```
 Binance WS ──┐                         ┌─> market.derived.{venue}.{symbol}
 Coinbase WS ─┼─> producer ─> Redpanda ─┼─> TimescaleDB  (hypertables + caggs)
 Tardis replay┘   (asyncio)  (protobuf) └─> ClickHouse   (ReplacingMergeTree)
 Databento DBN ──> replay driver ↑            ↑ processor: books -> features
                                 └── archiver -> hive-partitioned parquet (zstd)
```

## What it does

- **Ingest** — one asyncio producer, venue adapters only at the edge
  (`producer/venues.py`); the core never parses an exchange payload. Protobuf
  on the wire (Confluent `RecordNameStrategy`: Trade / OrderBookSnapshot /
  OrderBookDelta share a topic, each with its own Schema Registry subject).
  Idempotent producer, lz4, non-blocking async backpressure — a full local
  queue yields to the event loop instead of freezing WebSocket keepalives.
- **Reconstruct** — per-(venue,symbol) L2 books from snapshot + delta streams;
  sequence-gap detection (Binance U/u chain) drops the book until the next
  snapshot rather than serving corrupt state. Features per book event: mid,
  microprice, order-book imbalance (top-1/top-5), effective spread.
- **Store** — batched dual sink (psycopg3 pipeline + clickhouse-connect,
  written concurrently, offsets committed only after both flushes).
  `latency_us` is derived in-database from two monotonic stamps:
  `recv_ts_ns` (first statement of the receive loop) and `store_ts_ns`
  (immediately before flush execution) — it measures when data became
  *queryable*, not when a callback fired.
- **Replay** — the parity claim is mechanical, not aspirational:
  [tardis-machine](https://github.com/tardis-dev/tardis-machine) impersonates
  the live Binance WS API, so historical data flows through the *verbatim*
  production parser. Databento DBN (CME ES futures, MBP-10) drives the same
  publish seam from a file iterator at >115k records/sec.
- **Archive** — standalone consumer group dumps every raw topic to
  hive-partitioned zstd parquet (`type/venue=/date=/hour=/`); offsets are
  committed only after tmp-file → fsync → atomic rename, so a crash replays
  into an identical part file instead of losing an hour.
- **Observe** — Prometheus + Grafana (provisioned dashboard): tick-to-store
  P99, msg/s per venue, book gaps, rows/s, archiver lag.

## Numbers (all empirical, all reproducible)

| Claim | Evidence |
|---|---|
| Lossless live capture | 1-h soak: 88,476 trades, TS == CH row-identical, 0 mid-run gaps, 0 empty minutes |
| Lossless replay (M3) | 5-min Tardis window: 15,503 trades + 3,000 deltas, tick-for-tick parity, 0 gaps with U/u chain active |
| Institutional throughput | 288,530 DBN records replayed at **116,714 rec/s**; processor drained the full firehose, 276,961 features exact, 0 gaps |
| Determinism (L4) | Same 2,000-frame slice replayed twice → identical book-state hash |
| Archive integrity | Row-exact parquet vs topic watermarks across every stable (type, venue) set |
| Tick-to-store latency | **P50 20.4ms / P99 63.4ms** over a 1-hour live soak (96,471 samples, 0 gaps, exact dual-store parity). The tuning ladder that got there — 3.7s → 241ms → 63ms — is in `data/p3_results.txt`, one measured knob per rung: pipelined background flush, sub-window poll timeout, ClickHouse `async_insert` |
| Throughput ceiling (stated, measured) | At a sustained 3,000 rec/s replay the single-process consumer loses **nothing** (0 gaps) but accumulates lag — the Python book+features loop saturates at a few k msg/s. Live multi-venue crypto is ~100 msg/s. Scaling path is the standard one: partition the topic, parallel consumers |

## Why this isn't fake streaming

Most portfolio "streaming" projects batch a CSV through Kafka and call it a
day. The difference here is falsifiability: every claim above has a metric, a
fixed-window store query, or a golden-hash test behind it, and the pipeline
was reviewed by an adversarial QA gate (full transcript in the project log)
that rejected builds for real bugs — a sync `poll()` starving the event loop,
a measurement harness with `now()`-window skew, ClickHouse silently merging
multi-fill trades that shared an exchange sequence number. The bugs that
matter in market data are the silent ones; the architecture is designed so
they surface as numbers that refuse to reconcile.

## Findings worth stealing

- **Timestamp units are venue folklore.** Binance live sends 13-digit ms;
  Tardis replays the same field as 16-digit µs; Databento is ns-native.
  One unit-aware normalize function, probe-anchored tests, or you are
  silently off by 1000×.
- **MDP3 `sequence` is not a trade id.** Multi-fill events (one aggressor
  sweeping several resting orders) share `sequence` and `ts_event` — 319
  collisions in a 5-minute ES slice. Any store keyed on it dedups real fills.
- **Measure with fixed literals.** Sequential `now()`-relative windows against
  two stores produce phantom parity failures; the stores were row-identical
  all along.

## Caveat: the monotonic clock

`recv_ts_ns` / `store_ts_ns` are `CLOCK_MONOTONIC` readings — comparable only
within one host. The latency numbers are honest while producer and processor
share a machine (this deployment). Split them across hosts and `latency_us`
becomes fiction; you need PTP-disciplined wall clocks and a different trap.
This is a deliberate single-host design choice, documented rather than hidden.

## What this is not

No trading strategy, no Kubernetes, no cloud deployment, no ML price
prediction, no Spark/Delta Lake. Infra signal, not research signal — the
scope guardrails are in the master plan and they held.

## Run it

```bash
docker compose up -d                      # 9 services, digest-pinned, healthchecked
.venv/bin/python -m producer.producer     # live: Binance + Coinbase
.venv/bin/python -m processor.consumer    # books -> features -> both stores
.venv/bin/python -m archiver.archiver     # raw topics -> parquet
.venv/bin/python -m producer.producer --replay tardis   # historical, same parser
.venv/bin/python -m producer.replay_databento           # CME ES capstone
pytest tests/ -q                          # 46 contract/unit/determinism tests
```

Grafana: http://localhost:3000 · Prometheus: http://localhost:9090 ·
Redpanda console: http://localhost:8080

## Decisions log

Schema frozen at M4 (`proto/marketdata.proto`); storage DDL, test spec, and
phase gates live in `docs/`. The full decision record — including every
rejected QA finding and the evidence that rejected it — is part of the
project's working log, because "we considered and refused X" is half the
value of a design.
