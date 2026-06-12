# Data Formats — empirical findings (Day 2 probe)

Source of truth = captured data, not docs. Live capture: 5 min btcusdt, 12,341 msgs (`data/raw/binance_sample.jsonl`, local only). Replay: tardis-machine v16.5.0, 2026-06-01 (first-of-month free).

## Live Binance Spot WS (`wss://stream.binance.com:9443`)

| Stream | Keys | Notes |
|---|---|---|
| `btcusdt@depth` (diff deltas) | `e,E,s,U,u,b,a` | **E = 13-digit ms.** `U`/`u` = first/final update ID. 5-min continuity check: 0 gaps, spot rule `U == prev_u + 1` verified empirically. Qty `"0.00000000"` = level delete. ~1 msg/s. |
| `btcusdt@depth20@100ms` (partial book) | `lastUpdateId, bids, asks` | **No timestamps at all.** No event time, no symbol. ~10/s. Useful for quick book init, NOT for the sync algorithm (REST snapshot has same shape + higher depth). |
| `btcusdt@trade` | `e,E,s,t,p,q,T,m,M` | E = event ms, T = trade ms, m = buyer-is-maker. ~30/s quiet market. |

Prices/quantities are **strings** in all streams — parse explicitly, never implicit float coercion.

## Tardis-machine replay (`http://localhost:8000/replay?options=...`)

- Wraps native messages: `{localTimestamp: ISO-8601 w/ 100ns, message: <native>}` — inner `data` is byte-identical schema to live (`e,E,s,U,u,b,a`). Same consumer code works. ✅
- ⚠️ **TIMESTAMP TRAP: replay `E` = 16-digit MICROSECONDS** (live = 13-digit ms). Producer MUST normalize on ingest (`if E > 1e14: E //= 1000`) or replay timestamps are 1000× off. This is the exact failure class in testing-and-ci.md L1.5 — now with an empirical instance.
- Free tier: first day of each month, no API key. Cache volume mounted (`tardis-cache`) — without it every replay re-downloads.
- depth channel replay: 600 msgs/min (deltas @100ms batching).

## Databento ES MBP-10 — VERIFIED (sample pulled, $0.09)

Sample: `ES.c.0` (continuous front month) 2026-06-09 14:00→14:05 UTC, 288,530 records, 6.6MB DBN-zst (`data/raw/databento_es_sample.dbn.zst`, local only).

- **ts_event + ts_recv both native nanoseconds** w/ tz — zero conversion needed, matches DateTime64(9). (Binance needs ms→ns ×1e6; Tardis replay µs→ns ×1e3. Three sources, three units — the normalize-at-ingest function is mandatory, unit-tested.)
- **Model difference vs Binance:** MBP-10 rows carry the triggering event (`action` A/C/M, `side`, `price`, `size`, `sequence`) AND the full top-10 book state per row (`bid_px_00..09` etc). Not delta-only — each record is event + resulting book. Producer maps action→OrderBookDelta; book-state columns double as free ground truth for reconstruction tests (L4 gold).
- **`sequence` monotonic int** — gap detection works same as Binance U/u.
- **Rate reality check: ~960 msg/s sustained** (vs Binance BTC ~41 msg/s). The CME firehose is the real volume test — Gemini's GIL/batching concerns (MSG_003) are not theoretical at this rate.
- Cost discipline: probe script quotes via `metadata.get_cost` BEFORE pulling, hard-aborts over $0.50. Capstone pull (1 week) deferred to Phase 3, estimate ~$10-15.

## Implications for the .proto (Day 3)

1. `event_ts_ns`: producer converts ms (live) / µs (replay) → ns at ingest; store the unit conversion in ONE function with unit tests.
2. depth20 partial stream has no event time → `event_ts_ns = 0` sentinel or omit; do not fake it from recv time.
3. String decimal parsing: exact decimal→float64 conversion at the producer boundary only.

## Phase-3 finding (2026-06-12): MDP3 multi-fill `sequence` collisions
- 319 of 11,569 T-action records in the Day-2 ES slice share (`sequence`,
  `ts_event`) with another fill — one aggressor sweeping multiple resting
  orders emits one record per fill, same packet sequence. 94 of those groups
  are identical even in (price, size).
- Consequence: `sequence` is NOT a unique trade id. ClickHouse trades
  (ReplacingMergeTree, ORDER BY ... trade_id — frozen DDL) silently merged
  319 real fills when trade_id=sequence. Producer maps trade_id to a
  deterministic per-replay trade ordinal instead (producer/replay_databento.py);
  exchange sequence remains in the source .dbn file.
