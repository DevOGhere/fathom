# Fathom — Testing & CI Specification (v1.0, AUDIT-PASSED)

Consensus reached 2026-06-11T23:09Z between FABLE (spec), GEMINI/AUDITOR (challenge), and Oji (DE hardening layer). QA gate cleared per MSG_013. No test code predates this spec — tests are the contract, code conforms.

## Framing

- **No deploy target → no classic CD.** "CD" = GHCR image push on `v*`/`phase-*` tags only. Stated honestly in README.
- **IRON RULE: CI never touches live market data.** Committed fixtures only (~1000 recorded Binance messages). Live WS = dev/demo only. Every flaky test trains you to ignore red builds.
- **Workflow:** branch + PR-to-main. Heavy lanes gate on merge intent.

## Test pyramid

### L1 — Unit (every push, <60s, no infra)

Order book reconstruction:
1. Snapshot init → book equals snapshot
2. `qty == 0` (`0.0` or `"0"`) → level **deleted** (`del`), never stored as zero — ghost liquidity check
3. Zero-qty delete for **non-existent** level → safely ignored
4. Delta replaces quantity (never sums)
5. New level → correct sorted position
6. Gap detect (Spot rule: `current_U == previous_u + 1`) → book invalidated + `sequence_gaps_total` bump; desynced book is NEVER patched — drop state, re-snapshot
7. Binance sync dance: discard buffered events `u <= snapshot_lastUpdateId`; first applied event must satisfy `U <= snapshot_lastUpdateId + 1 <= u`
8. Crossed book (`max(bids) >= min(asks)`) → flagged; transient-cross nuance: verify persistence after next sequential update before declaring corruption
9. **Bottom fall-out:** updates for price levels absent from the depth-limited snapshot → handled gracefully, no IndexError, no fixed-bounds assumption
10. **Sequence wraparound / session reset:** int64 types; exchange seq reset to 0 → handled as session reset, NOT a false fatal gap

Feature math (golden values, `pytest.approx(rel_tol=1e-9)` — NEVER raw `==` on floats):
11. Microprice exact vs hand-computed value
12. Zero qty both sides → mid, not NaN
13. OBI all-bid = +1.0; symmetric = 0.0; top-5 with <5 levels defined
14. Effective spread: no trade in window → `null` NOT zero; negative spread → stale flag

### L1.5 — DE hardening (Oji's production layer, every push)

- **Timestamps:** `event_ts` vs `recv_ts` never mixed (type-level separation); UTC everywhere; `datetime.now(timezone.utc)` only (`utcnow()` banned via ruff DTZ rules); ISO week-year boundary test (Dec-29 data must not land in week 1); out-of-order `event_ts` → defined behavior
- **Late data:** closed OHLCV bar + late trade → grace window; inside = update; outside = **`is_late_arrival = true` on primary table** (Wide & Filter — Solution B, audit-locked). Single ingest buffer, linear append. `*_clean` views ship WITH the DDL (`WHERE is_late_arrival = false`) so the filter can't be forgotten. NEVER silent drop, NEVER silent merge. `late_arrivals_total` metric.
- **Stalled source:** WS silence ≠ no data. Mock WS server test: ping frame → client pongs within deadline (Binance disconnects non-ponging clients); separate test distinguishes quiet-market (control frames alive) from dead socket. Exact ping cadence verified empirically at Day 2 probe.
- **All-or-none split policy:** order book deltas = ZERO tolerance (stateful chain — missing 12 means 13/14 NOT applied, snapshot reset). Trades = tolerant (independent events — keep 13/14, log gap, bump metric). Both enforced by separate tests.

### L2 — Contract (every push)

- `protoc` compiles clean; round-trip encode/decode equality for every message type
- `buf breaking` vs main — machine-enforced schema freeze (M4)

### L3 — Integration (PR-to-main only, ~3min, Docker on runner)

- `docker compose -f docker-compose.yml -f docker-compose.ci.yml up` → all 4 healthchecks green (CI overlay caps memory: Redpanda `--memory=512M`, ClickHouse `max_server_memory_usage=1GB`, Postgres `shared_buffers=128MB` — GH runners are ~7GB, OOM exit-137 otherwise) + `timeout-minutes` caps
- Produce → Redpanda → consume byte equality; SR register + fetch-back
- TimescaleDB DDL idempotent (2× apply) + hypertable exists; ClickHouse DDL + insert/select round-trip
- Storage types: `TIMESTAMPTZ` (Timescale), `DateTime64(9, 'UTC')` (ClickHouse — nanosecond, per master plan)

### L4 — Replay determinism (PR + nightly)

- Golden fixture → final book state hash == committed hash (values quantized to 1e-8 before hashing)
- Run 2× → identical output (THE proof of live/replay parity)
- Fixture with deleted message → exactly 1 gap + reset path

### Excluded from CI (deliberate)

- Latency assertions (shared-runner noise — local `make bench`, documented numbers; CI checks histogram *exists*, not values)
- Stress harness (manual dispatch — GEMINI-QA domain: 15k msg/s replay flood, gap injection)
- Anything live

## Trigger matrix

| Trigger | Runs | Boundary rationale |
|---|---|---|
| push any branch | lint (ruff + DTZ) + L1 + L1.5 + L2 | <60s, never skip pushing |
| PR → main | + L3 + L4 | heavy lane on merge intent |
| paths `proto/**` | + `buf breaking` | schema scrutiny automatic |
| paths `sql/**` | + DDL idempotency | storage contract |
| nightly cron | full + long replay | bit-rot catch, zero human cost |
| manual dispatch | stress harness | expensive, adversarial |
| tag `v*`/`phase-*` | GHCR image push | the whole "CD" |

## Hygiene (audit beyond-scope adds)

- CI secrets via GH encrypted secrets only; zero secrets in compose files
- `requirements.txt` pinned + `pip --require-hashes`; Dependabot weekly
- Fixtures = own recorded WS capture, attribution note in README (Binance ToS)
- Data structures: `SortedDict`/sortedcontainers for book sides — no list sorts or full dict scans in the message loop (socket buffer backup → silent TCP disconnects)

## Sequencing

- CI skeleton + L1/L2 lanes: land Day 3 (with proto)
- Order book test cases: written BEFORE the OrderBook class (Phase 2) — test-first
- L3/L4: wired end of Phase 0

## Provenance

- Audit thread: vault `Agent Chillpad/Fathom Project Discussion.md` MSG_009 → MSG_013
- KD edge cases: vault `Agent Chillpad/Fathom Order Book Validations.md` (6 conditions, all mapped into L1 above)
- Master plan: vault `Projects/Fathom — Kafka Market Data Pipeline.md`
