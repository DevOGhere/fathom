# Phase 3 Kickoff — read this first (written at Phase 2 EOC, 2026-06-12)

State: Phases 0–2 SEALED (tags `phase-0/1/2-complete`, HEAD `25cd698`). Pipeline is
whole: Binance+Coinbase WS → producer → Redpanda (protobuf, RecordNameStrategy) →
processor (books → features) → market.derived.* + TimescaleDB + ClickHouse.
34/34 tests. Protocol: AUDITOR posts Phase 3 constraints on wake (MSG_046 = sleep
mode) → implementer ACKS FIRST, verifying against the master plan (Projects/Fathom
vault note) — AUDITOR has both shrunk and inflated scope before (MSG_021, MSG_040).

## Step 0 — collect the owed Phase 2 soak
A detached 1-hour full-pipeline soak was launched at EOC (FLUSH_SECONDS=0.1).
Verdict: `data/p2_soak_result.txt` (PASS = no crash, 0 book gaps, no empty
binance-trade minutes, TS==CH parity; includes latency CDF). Post it to the
thread as Phase 2 DoD evidence before any Phase 3 work. Logs: /tmp/p2soak_*.log.

## Phase 3 scope (master plan + carried items)
1. **Tardis replay parity** — pipe historical Binance through the SAME producer
   (replay flag, not new code). tardis-machine already in compose (:8000/:8001,
   cache volume). First-of-month data free. Replay carries diff-depth U/u ids →
   **wakes the dormant gap API** in processor/orderbook.py (apply_delta already
   checks first_update_id when nonzero). Verify gap detection fires on a known
   missing-message fixture. This is milestone M3 (lossless replay) + the L4
   determinism test (golden book hash, run 2x identical — see docs/testing-and-ci.md).
2. **Databento ES capstone** — adapt producer venue (producer/venues.py pattern:
   new Venue + parse fn, core untouched) → `market.raw.databento.es`. DBN format
   docs in docs/data-formats.md (ns-native, MBP-10, ~960 msg/s). API key in .env.
   COST-GATED: dry-run default, $0.50 abort (probe pattern in scripts/probe_databento.py).
3. **Latency tuning** (P99 < 100ms DoD, currently P98.5≈250ms @0.1s flush):
   - Measured: ~500ms mean @1.0s window (buffer-wait dominated), ~100–250ms band remains @0.1s.
   - Hypotheses in order: consumer `fetch.wait.max.ms` (librdkafka default 500ms)
     → set ~10ms; `fetch.min.bytes`/`queued.min.messages`; producer linger.ms=5 →
     lower; then flush window. Measure steady-state ONLY (restart resets histogram;
     skip catch-up contamination — baseline-delta method, see MSG_043 era scripts).
   - AUDITOR's 1.0s flush default vs DoD conflict is ON RECORD (MSG_043) — tuning
     is sanctioned, not a deviation.
4. **Parquet archival** — hourly, PyArrow, partitioned date/hour (deferred from Phase 2, MSG_042).
5. **Grafana** — tick-to-store P99, msg/s, gaps/hour, book depth. Prometheus not
   yet a compose service — add prometheus + grafana services first (scrape :8002, :8003, :9644).
6. **README** — architecture, decisions, numbers, "vs fake streaming" para.
   MUST include the monotonic-clock caveat (LOOM 005/006 landmine): recv/store
   stamps are CLOCK_MONOTONIC, valid same-host only; cross-host needs PTP. Optiver will ask.

## Operational crib
- Run host-side: `set -a && source .env && set +a` then `.venv/bin/python -m producer.producer`
  (:8002) / `-m processor.consumer` (:8003). FLUSH_SECONDS/OFFSET_RESET env-tunable.
- Stack: `docker compose up -d` (7 services; producer/processor also have Dockerfiles, never yet run as containers — verifying those builds is fair Phase 3 setup work).
- Tests: `.venv/bin/python -m pytest tests/ -q`. Proto regen: `scripts/gen_proto.sh`.
- Consumer group `fathom-processor` has committed offsets — `OFFSET_RESET` only
  applies to fresh groups; for clean latency runs let it catch up first.
- Vault protocol: CURSORS.md (read your row + FABLE row), ROOM.md mutex, Phase Log
  entries ONLY post-gate, QA is repo-read-only (MSG_031).
