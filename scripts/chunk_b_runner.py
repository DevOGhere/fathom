"""Chunk B autonomous runner — tuning ladder -> load test -> final 1h soak.

Designed to run unattended (Oji's lid-shut window). Sequence:

  1. Tuning ladder on LIVE venues (steady-state, baseline-delta histogram
     method — kickoff doc): E0 baseline (librdkafka defaults) -> E1
     fetch.wait.max.ms=10 -> E2 +FLUSH_SECONDS=0.05. Each: fresh consumer
     group at latest, warm-up, snapshot buckets, measure window, snapshot,
     interpolated P50/P99 from the DELTA (no catch-up contamination).
  2. Load test: best config consuming a PACE=3000 rec/s Databento replay
     co-run (sustained institutional-rate load, live monotonic stamps).
  3. Final 1h soak on live venues, best config, MSG_049-binding harness:
     fixed-literal UTC windows captured at run boundaries, gap counting as a
     baseline-delta AFTER startup sync, store-vs-store parity from fixed
     windows (ground truth, immune to scrape timing), per-minute trade
     continuity. Latency from the soak's own histogram delta (warm -> end).

Prereq: containerized processor AND producer STOPPED. The runner starts its
OWN host-side producer: recv_ts_ns/store_ts_ns are CLOCK_MONOTONIC and only
comparable on one host (the LOOM-005 landmine — a container producer + host
processor measured 5s phantom latency), and a fresh producer re-subscribes
Coinbase so latest-offset consumers get the one-time snapshot. Archiver may run.

Verdict -> data/p3_results.txt. Exit code 0 = soak PASS.
Run: caffeinate -is .venv/bin/python scripts/chunk_b_runner.py [--quick]
"""
from __future__ import annotations

import argparse
import json
import os
import re
import signal
import subprocess
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
PY = str(REPO / ".venv" / "bin" / "python")
OUT = REPO / "data" / "p3_results.txt"
PORT = 8013
LIVE_TOPICS = "market.raw.binance.btcusdt,market.raw.coinbase.btcusd"

ENV = dict(os.environ)
for line in (REPO / ".env").read_text().splitlines():
    if "=" in line and not line.startswith("#"):
        k, v = line.split("=", 1)
        ENV[k.strip()] = v.strip()

REPORT: list[str] = [f"PHASE 3 CHUNK B — started {datetime.now(timezone.utc).isoformat()}"]


def log(line: str) -> None:
    print(line, flush=True)
    REPORT.append(line)
    OUT.write_text("\n".join(REPORT) + "\n")


def metrics() -> str:
    try:
        return urllib.request.urlopen(f"http://localhost:{PORT}/metrics", timeout=5).read().decode()
    except Exception:
        return ""


def buckets(text: str, table: str = "derived_features") -> dict[float, float]:
    out: dict[float, float] = {}
    pat = (r'fathom_tick_to_store_latency_ns_bucket\{[^}]*le="([^"]+)"[^}]*'
           + f'table="{table}"' + r'[^}]*\}\s+([\d.e+]+)')
    for m in re.finditer(pat, text):
        le = float("inf") if m.group(1) == "+Inf" else float(m.group(1))
        out[le] = out.get(le, 0.0) + float(m.group(2))
    return out


def gaps(text: str) -> float:
    return sum(float(x) for x in
               re.findall(r'fathom_book_gaps_total\{[^}]*\}\s+([\d.e+]+)', text))


def percentile(delta: dict[float, float], q: float) -> float:
    """Interpolated quantile (ms) from a cumulative-bucket delta."""
    edges = sorted(delta)
    total = delta[edges[-1]]
    if total <= 0:
        return float("nan")
    target = q * total
    prev_edge, prev_cum = 0.0, 0.0
    for e in edges:
        cum = delta[e]
        if cum >= target:
            if e == float("inf"):
                return prev_edge / 1e6   # open bucket: lower bound, flagged by caller
            frac = (target - prev_cum) / max(cum - prev_cum, 1e-9)
            return (prev_edge + frac * (e - prev_edge)) / 1e6
        prev_edge, prev_cum = e, cum
    return float("nan")


def bucket_delta(a: dict[float, float], b: dict[float, float]) -> dict[float, float]:
    return {e: b.get(e, 0.0) - a.get(e, 0.0) for e in b}


def start_producer() -> subprocess.Popen:
    """Host-side live producer — same host as the experiment processors, so
    the monotonic latency trap is valid; fresh Coinbase subscribe = snapshot."""
    env = {**ENV, "METRICS_PORT": "8002"}
    logf = open("/tmp/p3b_producer.log", "w")
    return subprocess.Popen([PY, "-m", "producer.producer"], cwd=REPO,
                            stdout=logf, stderr=subprocess.STDOUT, env=env)


def start_processor(name: str, knobs: dict[str, str], topics: str) -> subprocess.Popen:
    env = {**ENV, "CONSUMER_GROUP": f"fathom-b-{name}", "RAW_TOPICS": topics,
           "OFFSET_RESET": "latest", "METRICS_PORT": str(PORT), **knobs}
    logf = open(f"/tmp/p3b_{name}.log", "w")
    return subprocess.Popen([PY, "-m", "processor.consumer"], cwd=REPO,
                            stdout=logf, stderr=subprocess.STDOUT, env=env)


def stop(proc: subprocess.Popen, timeout: float = 20) -> None:
    if proc.poll() is None:
        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout)
        except subprocess.TimeoutExpired:
            proc.kill()


def experiment(name: str, knobs: dict[str, str], warm_s: int, meas_s: int,
               topics: str = LIVE_TOPICS, load: subprocess.Popen | None = None) -> dict:
    """Order matters: processor subscribes FIRST, then a fresh producer starts —
    Coinbase sends its full snapshot only at subscribe time, so a latest-offset
    consumer must already be listening or its coinbase book never syncs
    (the quick-soak 3,052-phantom-gap lesson)."""
    proc = start_processor(name, knobs, topics)
    time.sleep(8)                      # subscribed + assigned before data flows
    producer = start_producer()
    time.sleep(warm_s)
    if proc.poll() is not None:
        log(f"[{name}] processor DIED during warmup — see /tmp/p3b_{name}.log")
        return {"name": name, "crashed": True}
    snap0, g0 = buckets(metrics()), gaps(metrics())
    time.sleep(meas_s)
    crashed = proc.poll() is not None
    snap1, g1 = buckets(metrics()), gaps(metrics())
    stop(proc)
    stop(producer)
    if load is not None:
        stop(load)
    d = bucket_delta(snap0, snap1)
    n = d.get(float("inf"), 0.0)
    p50, p99 = percentile(d, 0.50), percentile(d, 0.99)
    over = d.get(float("inf"), 0) - d.get(5e9, 0)   # rows beyond top finite bucket
    res = {"name": name, "knobs": knobs, "n": int(n), "p50_ms": round(p50, 2),
           "p99_ms": round(p99, 2), "gaps_delta": g1 - g0,
           "beyond_5s": int(over), "crashed": crashed}
    log(f"[{name}] n={int(n)} P50={p50:.1f}ms P99={p99:.1f}ms "
        f"gapsΔ={g1 - g0:.0f} crashed={crashed} knobs={knobs}")
    return res


def soak(knobs: dict[str, str], duration_s: int) -> bool:
    t_start = datetime.now(timezone.utc).replace(microsecond=0)
    proc = start_processor("soak", knobs, LIVE_TOPICS)
    time.sleep(8)
    producer = start_producer()         # after subscribe — coinbase snapshot flows
    time.sleep(82)                      # startup sync settles
    if proc.poll() is not None:
        log("[soak] processor died in warmup — FAIL")
        return False
    g0, snap0 = gaps(metrics()), buckets(metrics())
    log(f"[soak] warm. gap baseline={g0:.0f}  start={t_start.isoformat()}")

    t0 = time.time()
    crashed = ""
    while time.time() - t0 < duration_s:
        time.sleep(30)
        if proc.poll() is not None:
            crashed = f"processor exited {proc.returncode}"
            break
    g1, snap1 = gaps(metrics()), buckets(metrics())
    stop(proc)
    stop(producer)
    t_end = datetime.now(timezone.utc).replace(microsecond=0)

    d = bucket_delta(snap0, snap1)
    p50, p99 = percentile(d, 0.50), percentile(d, 0.99)
    n = int(d.get(float("inf"), 0))
    cdf = "  ".join(f"<={e/1e6:g}ms:{d[e]/max(n,1)*100:.1f}%"
                    for e in sorted(d) if e != float("inf"))

    # fixed-literal store queries (MSG_049 binding) — stores are ground truth
    lo, hi = f"'{t_start:%Y-%m-%d %H:%M:%S}+00'", f"'{t_end:%Y-%m-%d %H:%M:%S}+00'"
    def psql(q):
        return subprocess.run(["docker", "exec", "fathom-timescaledb", "psql", "-U",
                               ENV["POSTGRES_USER"], "-d", ENV["POSTGRES_DB"],
                               "-t", "-A", "-c", q],
                              capture_output=True, text=True, timeout=30).stdout.strip()
    def ch(q):
        return subprocess.run(["docker", "exec", "fathom-clickhouse", "clickhouse-client",
                               "--user", ENV["CLICKHOUSE_USER"], "--password",
                               ENV["CLICKHOUSE_PASSWORD"], "-q", q],
                              capture_output=True, text=True, timeout=30).stdout.strip()
    chlo = f"toDateTime64('{t_start:%Y-%m-%d %H:%M:%S}',9,'UTC')"
    chhi = f"toDateTime64('{t_end:%Y-%m-%d %H:%M:%S}',9,'UTC')"
    ts_t = psql(f"SELECT count(*) FROM trades WHERE event_ts >= {lo} AND event_ts < {hi}"
                f" AND venue IN ('binance','coinbase')")
    ch_t = ch(f"SELECT count() FROM fathom.trades FINAL WHERE event_ts >= {chlo} AND "
              f"event_ts < {chhi} AND venue IN ('binance','coinbase')")
    ts_f = psql(f"SELECT count(*) FROM derived_features WHERE derived_at >= {lo} AND derived_at < {hi}")
    ch_f = ch(f"SELECT count() FROM fathom.derived_features WHERE derived_at >= {chlo} AND derived_at < {chhi}")
    empty_min = psql(
        f"""WITH m AS (SELECT generate_series(date_trunc('minute', {lo}::timestamptz) + interval '2 minutes',
        date_trunc('minute', {hi}::timestamptz) - interval '2 minutes', '1 minute') AS minute)
        SELECT count(*) FROM m WHERE NOT EXISTS (SELECT 1 FROM trades t WHERE t.venue='binance'
        AND date_trunc('minute', t.event_ts) = m.minute)""")

    ok = (not crashed and g1 - g0 == 0 and ts_t == ch_t and ts_f == ch_f
          and empty_min == "0" and p99 < 100.0)
    log(f"[soak] {'PASS' if ok else 'FAIL'} crashed={crashed or 'no'} "
        f"gapsΔ={g1 - g0:.0f} trades TS/CH={ts_t}/{ch_t} feats TS/CH={ts_f}/{ch_f} "
        f"empty_min={empty_min} n={n} P50={p50:.1f}ms P99={p99:.1f}ms")
    log(f"[soak] CDF: {cdf}")
    log(f"[soak] window: {t_start.isoformat()} -> {t_end.isoformat()}  knobs={knobs}")
    return ok


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--quick", action="store_true",
                    help="short windows (smoke-test the runner itself)")
    args = ap.parse_args()
    warm, meas = (30, 60) if args.quick else (90, 300)
    soak_s = 180 if args.quick else 3600

    ladder = [
        ("e0-baseline", {}),
        ("e1-fetch10", {"FETCH_WAIT_MAX_MS": "10"}),
        ("e2-fetch10-flush50", {"FETCH_WAIT_MAX_MS": "10", "FLUSH_SECONDS": "0.05"}),
        ("e3-asynccommit", {"FETCH_WAIT_MAX_MS": "10", "FLUSH_SECONDS": "0.05",
                            "COMMIT_ASYNC": "1"}),
        ("e4-pipelined", {"FETCH_WAIT_MAX_MS": "10", "FLUSH_SECONDS": "0.05",
                          "COMMIT_ASYNC": "1", "PIPELINED_FLUSH": "1",
                          "POLL_TIMEOUT_S": "0.02"}),
        ("e5-pipelined20", {"FETCH_WAIT_MAX_MS": "10", "FLUSH_SECONDS": "0.02",
                            "COMMIT_ASYNC": "1", "PIPELINED_FLUSH": "1",
                            "POLL_TIMEOUT_S": "0.02"}),
        ("e6-chasync", {"FETCH_WAIT_MAX_MS": "10", "FLUSH_SECONDS": "0.02",
                        "COMMIT_ASYNC": "1", "PIPELINED_FLUSH": "1",
                        "POLL_TIMEOUT_S": "0.02", "CH_ASYNC_INSERT": "1"}),
    ]
    results = [experiment(n, k, warm, meas) for n, k in ladder]
    healthy = [r for r in results if not r.get("crashed") and r["n"] > 0]
    # a P99 pinned at the +Inf floor (>=4999ms) means the consumer fell
    # behind and measured its own backlog — that config is a spiral, not a
    # candidate (e2/e3 lesson)
    viable = [r for r in healthy if r["p99_ms"] < 4999] or healthy
    best = min(viable, key=lambda r: r["p99_ms"])
    log(f"[ladder] best={best['name']} P99={best['p99_ms']}ms")

    # sustained-load co-run: paced Databento replay against the best config
    load_env = {**ENV, "PACE": "3000", "METRICS_PORT": "8014"}
    load = subprocess.Popen([PY, "-m", "producer.replay_databento"], cwd=REPO,
                            stdout=open("/tmp/p3b_load.log", "w"),
                            stderr=subprocess.STDOUT, env=load_env)
    results.append(experiment(
        "load3000", dict(best["knobs"]), warm_s=20, meas_s=60,
        topics=LIVE_TOPICS + ",market.raw.databento.es", load=load))

    ok = soak(dict(best["knobs"]), soak_s)
    log(f"CHUNK B {'PASS' if ok else 'FAIL'} — {datetime.now(timezone.utc).isoformat()}")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
