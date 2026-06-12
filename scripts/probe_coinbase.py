"""Day-? probe: capture raw Coinbase L2 + trade messages to JSONL.

Throwaway recon (like probe_binance.py) — NOT pipeline code. Verifies the
public Coinbase Exchange feed endpoint/channels/auth and documents the message
shape BEFORE the producer parser is written (Phase-0 discipline: probe, then
build). We try the unauthenticated Coinbase Exchange (ex-Pro) feed with the
batched L2 channel + matches (trades) for BTC-USD.

Usage: .venv/bin/python scripts/probe_coinbase.py [--seconds 20]
Output: data/raw/coinbase_sample.jsonl + a printed type/field summary.
"""
import argparse
import asyncio
import json
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

import websockets

URL = "wss://ws-feed.exchange.coinbase.com"
SUB = {
    "type": "subscribe",
    "product_ids": ["BTC-USD"],
    "channels": ["level2_batch", "matches"],
}
OUT = Path(__file__).resolve().parent.parent / "data" / "raw" / "coinbase_sample.jsonl"


async def probe(seconds: float) -> None:
    OUT.parent.mkdir(parents=True, exist_ok=True)
    deadline = time.monotonic() + seconds
    counts: dict[str, int] = defaultdict(int)
    first_of_type: dict[str, dict] = {}

    # Coinbase's first level2 frame is the FULL book snapshot (>1 MiB for
    # BTC-USD) — far past the websockets 1 MiB default. Raise the cap.
    async with websockets.connect(URL, max_queue=4096, max_size=16 * 2 ** 20) as ws:
        await ws.send(json.dumps(SUB))
        print(f"connected + subscribed {datetime.now(timezone.utc).isoformat()}", flush=True)
        with OUT.open("w") as f:
            while time.monotonic() < deadline:
                timeout = deadline - time.monotonic()
                try:
                    raw = await asyncio.wait_for(ws.recv(), timeout=max(timeout, 0.1))
                except asyncio.TimeoutError:
                    break
                recv_ts_ns = time.monotonic_ns()
                msg = json.loads(raw)
                mtype = msg.get("type", "?")
                counts[mtype] += 1
                if mtype not in first_of_type:
                    first_of_type[mtype] = msg
                f.write(json.dumps({"recv_ts_ns": recv_ts_ns, "data": msg}) + "\n")
                if mtype == "error":
                    print("ERROR FRAME:", json.dumps(msg), flush=True)

    print("\ncounts:", dict(counts), flush=True)
    for mtype, sample in first_of_type.items():
        keys = list(sample.keys())
        print(f"\n[{mtype}] keys={keys}")
        print("  sample:", json.dumps(sample)[:400])
    print(f"\nfile: {OUT} ({OUT.stat().st_size} bytes)", flush=True)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--seconds", type=float, default=20.0)
    asyncio.run(probe(p.parse_args().seconds))
