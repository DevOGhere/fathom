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

## Databento (ES futures capstone) — PENDING

Needs account signup (Oji action, $125 free credit). Format inspection deferred until sample downloaded. Known from docs: MBP-10, ns timestamps, binary DBN format — verify empirically before trusting.

## Implications for the .proto (Day 3)

1. `event_ts_ns`: producer converts ms (live) / µs (replay) → ns at ingest; store the unit conversion in ONE function with unit tests.
2. depth20 partial stream has no event time → `event_ts_ns = 0` sentinel or omit; do not fake it from recv time.
3. String decimal parsing: exact decimal→float64 conversion at the producer boundary only.
