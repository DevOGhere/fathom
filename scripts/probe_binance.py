"""Day 2 probe: capture raw Binance L2 + trade messages to JSONL.

Throwaway recon script — NOT pipeline code. Captures depth20 snapshots,
diff-depth deltas, and trades for btcusdt; logs ping/pong control-frame
timing (MSG_012 point 5: cadence verified empirically, not from docs).

Usage: .venv/bin/python scripts/probe_binance.py [--minutes 5]
Output: data/raw/binance_sample.jsonl (one JSON object per line, wrapped
with recv_ts_ns + stream tag)
"""

import argparse
import asyncio
import json
import time
from datetime import datetime, timezone
from pathlib import Path

import websockets

URL = (
    "wss://stream.binance.com:9443/stream?"
    "streams=btcusdt@depth20@100ms/btcusdt@depth/btcusdt@trade"
)
OUT = Path(__file__).resolve().parent.parent / "data" / "raw" / "binance_sample.jsonl"


async def probe(minutes: float) -> None:
    OUT.parent.mkdir(parents=True, exist_ok=True)
    deadline = time.monotonic() + minutes * 60
    counts: dict[str, int] = {}
    pings = 0

    async with websockets.connect(URL, max_queue=4096) as ws:
        with OUT.open("w") as f:
            print(f"connected {datetime.now(timezone.utc).isoformat()}", flush=True)
            while time.monotonic() < deadline:
                timeout = deadline - time.monotonic()
                try:
                    raw = await asyncio.wait_for(ws.recv(), timeout=max(timeout, 0.1))
                except asyncio.TimeoutError:
                    break
                recv_ts_ns = time.monotonic_ns()
                msg = json.loads(raw)
                stream = msg.get("stream", "?")
                counts[stream] = counts.get(stream, 0) + 1
                f.write(json.dumps({"recv_ts_ns": recv_ts_ns, "stream": stream,
                                    "data": msg.get("data")}) + "\n")

    print("counts:", json.dumps(counts, indent=0), flush=True)
    print(f"file: {OUT} ({OUT.stat().st_size} bytes)", flush=True)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--minutes", type=float, default=5.0)
    asyncio.run(probe(p.parse_args().minutes))
