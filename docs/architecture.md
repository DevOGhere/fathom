# Fathom — End-to-End Architecture (file-level)

One diagram, every file that matters, every port, every hop from exchange tick
to queryable row. Boxes marked `[C]` are docker containers (digest-pinned,
healthchecked, `docker-compose.yml`); everything else runs host-side out of
`.venv` (same host = the monotonic latency trap stays valid).

```
══════════════════════════════════ SOURCES ══════════════════════════════════════

   LIVE                       LIVE                    HISTORICAL REPLAY
┌─────────────────┐   ┌──────────────────┐   ┌─────────────────────────────────┐
│  Binance WS     │   │  Coinbase WS     │   │ [C] fathom-tardis  :8000/:8001  │
│  depth20@100ms  │   │  level2_batch    │   │  /ws-replay = impersonates the  │
│  + trade        │   │  + matches       │   │  live Binance WS, diff-depth    │
└────────┬────────┘   └────────┬─────────┘   │  U/u ids + one-time snapshot    │
         │                     │             └────────┬────────────────────────┘
         │ wss                 │ wss                  │ ws (localhost:8001)
         │                     │                      │
         │                     │                      │      ┌──────────────────────────┐
         │                     │                      │      │ Databento DBN file       │
         │                     │                      │      │ data/raw/databento_es_   │
         │                     │                      │      │ sample.dbn.zst (MBP-10)  │
         │                     │                      │      └──────────┬───────────────┘
         ▼                     ▼                      ▼                 │ iterator (no WS)
═════════════════════════ INGEST — producer/ (host, :8002 metrics) ═══════════════
                                                                        │
  producer/producer.py     ◄─ the transport core. Never parses a       │
  │  _stream()                payload. recv_ts_ns = monotonic_ns()     │
  │  FathomProducer           FIRST LINE of the receive loop.          │
  │  .handle() ─ ws path      Idempotent + lz4 + async backpressure.   │
  │  .publish() ─ THE SEAM ◄──── ws venues and file iterators both ────┘
  │                             land here: one serializer set,          producer/
  │  producer/venues.py         one backpressure path                   replay_databento.py
  │    Venue dataclass                                                  (_levels, _diff,
  │    _binance_parse()    ◄─ the ONLY place each exchange's            synthetic contiguous
  │    _coinbase_parse()      dialect exists. Tardis venue =            ids, PACE knob)
  │    _relabel()             same parse fn, relabeled venue.
  │    tardis_binance_replay()
  │
  │  producer/normalize.py ◄─ unit-aware timestamps: live ms (13-digit),
  │                           tardis µs (16-digit), databento ns. One fn
  │                           or you are silently wrong by 1000x.
  ▼
  protobuf serialize — proto/marketdata.proto (FROZEN at M4: Trade,
  PriceLevel, OrderBookSnapshot, OrderBookDelta, DerivedFeatures, OHLCVBar)
  RecordNameStrategy: each msg type = own Schema Registry subject, shared topic
         │
         ▼
═════════════════════════ TRANSPORT — Redpanda [C] ═══════════════════════════════
┌──────────────────────────────────────────────────────────────────────────────┐
│ [C] fathom-redpanda   kafka :19092(host)/:9092(net)  SR :18081  admin :9644  │
│                                                                              │
│   market.raw.binance.btcusdt          market.raw.binance-replay.btcusdt      │
│   market.raw.coinbase.btcusd          market.raw.databento.es                │
│   market.derived.{venue}.{symbol}  ◄─ features published back by processor   │
│                                                                              │
│ [C] fathom-console :8080 — eyeballs on topics/groups                         │
└───────────────┬─────────────────────────────────────────────┬────────────────┘
                │ consumer group: fathom-processor             │ group: fathom-archiver
                ▼                                              ▼
═══════ PROCESS — processor/ (host, :8003 metrics) ═══   ═══ ARCHIVE — archiver/ ═══
                                                          (host, :8004 metrics)
  processor/consumer.py  ◄─ poll loop, fetch knobs
  │   (FETCH_WAIT_MAX_MS etc.), commit AFTER flush          archiver/archiver.py
  │                                                         │  subscribes ^market.raw..*
  ├─ processor/wire.py   ◄─ Confluent frame header          │  decodes via wire.py
  │   parsed by hand: magic + schema id + msg-index         │  buffers rows by (topic,type)
  │   → routes Trade/Snapshot/Delta off one topic           │  hourly + row-cap flush:
  │                                                         │  tmp → fsync → atomic rename
  ├─ processor/orderbook.py ◄─ THE reconstruction.          │  → THEN commit offsets
  │   dict[float,float] books, snapshot=authority,          ▼
  │   delta mutates, qty 0 deletes, U/u gap law:        data/parquet/{trade|snapshot|delta}/
  │   gap → drop book til next snapshot                     venue=X/date=Y/hour=H/
  │                                                         part-{partition}-{offset}.parquet
  ├─ processor/features.py ◄─ mid, microprice,              (zstd, hive-readable)
  │   OBI top1/top5, effective spread
  │
  └─ processor/sinks.py  ◄─ DualSink. store_ts_ns stamped at flush;
      │   batched executemany (psycopg3 pipeline) + clickhouse-connect,
      │   both stores written CONCURRENTLY, offsets commit only after both.
      │   latency_us = (store_ts_ns − recv_ts_ns)/1000, derived IN-DATABASE.
      │
      ├──────────────────────────────┬─────────────────────────────────────┐
      ▼                              ▼                                     │
┌────────────────────────┐  ┌─────────────────────────┐                    │
│ [C] fathom-timescaledb │  │ [C] fathom-clickhouse   │                    │
│ :5432                  │  │ :8123 / :9000           │                    │
│ sql/timescaledb_init   │  │ sql/clickhouse_init.sql │                    │
│  trades        (hyper) │  │  fathom.trades          │                    │
│  derived_features      │  │   (ReplacingMergeTree)  │                    │
│  ohlcv_1m/5m   (caggs) │  │  fathom.derived_features│                    │
│  *_clean views         │  │   (MergeTree) + views   │                    │
└────────────────────────┘  └─────────────────────────┘                    │
                                                                           │
═════════════════════════ OBSERVE ════════════════════════════════════════│═══════
┌──────────────────────────────────────┐   ┌──────────────────────────┐    │
│ [C] fathom-prometheus :9090          │   │ [C] fathom-grafana :3000 │    │
│ monitoring/prometheus.yml scrapes:   │──▶│ provisioned dashboard:   │◄───┘
│  :8002 producer   :8003 processor    │   │ monitoring/grafana/      │
│  :8004 archiver   :8005 replay       │   │ provisioning/dashboards/ │
│  redpanda:9644                       │   │ fathom.json (P99, msg/s, │
└──────────────────────────────────────┘   │ gaps, rows/s, archiver)  │
                                           └──────────────────────────┘
```

## The supporting cast

| Path | Job |
|---|---|
| `proto/marketdata.proto` | The frozen contract. `scripts/gen_proto.sh` regenerates `*_pb2` (gitignored — codegen-in-CI model) |
| `scripts/probe_*.py` | Empirical format captures (binance, coinbase, databento, tardis_ws) — every parser is anchored to a real capture, never to docs |
| `scripts/apply_ddl.sh` / `register_schema.py` | Idempotent DDL apply, SR registration |
| `scripts/chunk_b_runner.py` | Unattended benchmark rig: tuning ladder → paced load test → 1h soak |
| `tests/` (46) | Contract tests pinned to probe captures, U/u gap fixtures, L4 golden-hash determinism, DBN exact-reconstruction, archiver atomicity |
| `docs/data-formats.md` | The empirical findings log (timestamp unit matrix, MDP3 sequence collisions) |
| `data/p2_soak_result.txt`, `data/p3_results.txt` | Soak + benchmark verdicts, committed as evidence |
| `producer/Dockerfile`, `processor/Dockerfile` | Containerized variants of both host processes (compose services `producer`/`processor`) |

## Execution modes

| Mode | Command | What flows |
|---|---|---|
| Live | `python -m producer.producer` + `python -m processor.consumer` | Binance + Coinbase → full pipeline |
| Tardis replay | `python -m producer.producer --replay tardis` | Historical Binance through the verbatim live parser |
| Databento capstone | `python -m producer.replay_databento [PACE=n]` | CME ES MBP-10 from file, max-velocity or paced |
| Archive | `python -m archiver.archiver` | All raw topics → parquet, continuously |
| Benchmark | `python scripts/chunk_b_runner.py` | Ladder + load + soak, writes verdict |
```
