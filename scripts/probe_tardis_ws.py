"""Phase 3 probe: tardis-machine replay formats — BEFORE the parser branch.

Two endpoints probed (Phase-0 discipline: empirical capture, then code):
  1. WS  :8001 /ws-replay         — raw exchange-native frames (the parity path)
  2. HTTP :8000 /replay-normalized — normalized book_snapshot (the sync-first
     fetch mandated by AUDITOR MSG_052 constraint 1)

First-of-month data is free on tardis-machine without an API key; we use
2026-06-01 00:00-00:05 UTC binance btcusdt, channels depth@100ms + trade.

Output: first N frames of each shape to stdout + data/raw/tardis_sample.jsonl
Usage: .venv/bin/python scripts/probe_tardis_ws.py
"""
from __future__ import annotations

import asyncio
import json
import urllib.parse
import urllib.request
from collections import Counter
from pathlib import Path

import websockets

OUT = Path(__file__).resolve().parent.parent / "data" / "raw" / "tardis_sample.jsonl"
FROM, TO = "2026-06-01", "2026-06-01 00:05"
# /ws-replay takes flat query params (exchange/from/to), NOT an options blob —
# an options-style URL crashes tardis-machine's node process (uncaught
# exception, container restart required). After connect it expects a
# SUBSCRIBE message in the EXCHANGE'S OWN protocol — it impersonates the real
# Binance WS API. Probed empirically.
WS_SUBSCRIBE = json.dumps({
    "method": "SUBSCRIBE",
    "params": ["btcusdt@depth@100ms", "btcusdt@trade"],
    "id": 1,
})
HTTP_OPTS = json.dumps({
    "exchange": "binance", "symbols": ["BTCUSDT"],
    "from": FROM, "to": TO,
    "dataTypes": ["book_snapshot_10_100ms"],
})


async def probe_ws() -> None:
    url = ("ws://localhost:8001/ws-replay?exchange=binance"
           f"&from={urllib.parse.quote(FROM)}&to={urllib.parse.quote(TO)}")
    shapes: Counter[str] = Counter()
    first_of_shape: dict[str, str] = {}
    n = 0
    OUT.parent.mkdir(parents=True, exist_ok=True)
    with OUT.open("w") as f:
        async with websockets.connect(url, max_size=16 * 2 ** 20) as ws:
            await ws.send(WS_SUBSCRIBE)
            async for raw in ws:
                n += 1
                if n <= 2000:
                    f.write(raw if isinstance(raw, str) else raw.decode())
                    f.write("\n")
                msg = json.loads(raw)
                shape = (msg.get("stream")
                         or msg.get("data", {}).get("e", "?") if isinstance(msg, dict) else "?")
                if isinstance(msg, dict) and "stream" not in msg:
                    shape = msg.get("e", str(sorted(msg.keys()))[:80])
                shapes[str(shape)] += 1
                if str(shape) not in first_of_shape:
                    first_of_shape[str(shape)] = (raw if isinstance(raw, str) else raw.decode())[:400]
                if n >= 20000:
                    break
    print(f"WS frames read: {n}")
    for shape, count in shapes.most_common():
        print(f"\n=== shape {shape!r} x{count} ===\n{first_of_shape[shape]}")


def probe_http_snapshot() -> None:
    url = ("http://localhost:8000/replay-normalized?options="
           + urllib.parse.quote(HTTP_OPTS))
    with urllib.request.urlopen(url, timeout=120) as resp:
        for i, line in enumerate(resp):
            print(f"\n=== normalized line {i} ===\n{line.decode()[:600]}")
            if i >= 1:
                break


if __name__ == "__main__":
    print("--- HTTP /replay-normalized book_snapshot ---")
    probe_http_snapshot()
    print("\n--- WS /ws-replay raw ---")
    asyncio.run(probe_ws())
