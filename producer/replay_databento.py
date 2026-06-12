"""Databento ES capstone — institutional MBP-10 through the SAME pipeline.

Reads a local DBN file (the Day-2 cached slice by default — zero replay cost)
and drives the producer's publish seam at max velocity: no WS, no pacing, the
disk is the firehose. Plan gated MSG_050/052/053:

  - First record bootstraps a synthesized OrderBookSnapshot from its post-event
    book-state columns (bid/ask px+sz levels) — snapshot-first, same standard
    as the Tardis path.
  - Every subsequent record emits an OrderBookDelta computed as the DIFF
    between consecutive top-10 states (absolute qty; vanished level -> qty 0 =
    delete). The reconstructed book therefore equals the record's book-state
    columns EXACTLY at every step — DBN's own columns are the free L4 ground
    truth (docs/data-formats.md, locked Day 2).
  - Delta ids are a SYNTHETIC CONTIGUOUS counter (first==last==i, i+=1 per
    emitted delta). DBN `sequence` is matching-engine numbering and skips
    legally; what Phase 3 must prove is OUR pipeline loses nothing, and a
    fabricated-contiguous chain makes the processor's U/u gap detection a
    zero-loss assertion over the transport.
  - action T -> Trade. trade_id is a DETERMINISTIC TRADE ORDINAL, not the DBN
    `sequence`: MDP3 multi-fill events (one aggressor sweeping several resting
    orders) share sequence AND ts_event — 319 collisions in the Day-2 slice —
    and ClickHouse's ReplacingMergeTree (ORDER BY ... trade_id, frozen DDL)
    would silently merge those distinct fills into one row. The ordinal keeps
    every fill in both stores and is replay-stable; exchange sequence remains
    recoverable from the source DBN file. is_buyer_maker = aggressor was the
    ask side. price/size: DBN fixed-point 1e-9 -> float.
  - recv_ts_ns = time.monotonic_ns() at iterator yield (MSG_054: constraint
    withdrawn — live monotonic stamps are the whole point of the stress
    benchmark); ts_event (native ns) -> event_ts_ns.

Run (host):  .venv/bin/python -m producer.replay_databento [--dbn PATH]
"""
from __future__ import annotations

import argparse
import asyncio
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "proto"))
import marketdata_pb2 as md  # noqa: E402

from prometheus_client import start_http_server  # noqa: E402

from producer.producer import FathomProducer  # noqa: E402
from producer.venues import Venue  # noqa: E402

DEFAULT_DBN = Path(__file__).resolve().parent.parent / "data" / "raw" / "databento_es_sample.dbn.zst"
PX_SCALE = 1e-9          # DBN fixed-point price unit
UNDEF_PRICE = 2 ** 63 - 1  # DBN sentinel for an empty book slot

DATABENTO = Venue(
    name="databento", symbol="es",
    ws_url="", topic="market.raw.databento.es",
    parse=lambda _msg, _ts: None,   # not a WS venue; publish() only
)


def _levels(record) -> tuple[dict[float, float], dict[float, float]]:
    """Post-event top-10 state as {price: size} per side, sentinels dropped."""
    bids: dict[float, float] = {}
    asks: dict[float, float] = {}
    for lv in record.levels:
        if lv.bid_px != UNDEF_PRICE and lv.bid_sz > 0:
            bids[lv.bid_px * PX_SCALE] = float(lv.bid_sz)
        if lv.ask_px != UNDEF_PRICE and lv.ask_sz > 0:
            asks[lv.ask_px * PX_SCALE] = float(lv.ask_sz)
    return bids, asks


def _diff(prev: dict[float, float], curr: dict[float, float]) -> list:
    """Absolute-qty updates turning prev into curr; departed level -> qty 0."""
    out = [md.PriceLevel(price=p, quantity=q)
           for p, q in curr.items() if prev.get(p) != q]
    out.extend(md.PriceLevel(price=p, quantity=0.0)
               for p in prev if p not in curr)
    return out


async def replay(dbn_path: Path, pace: int = 0) -> dict[str, int]:
    """pace > 0 throttles to ~pace records/sec (steady-state load benchmark);
    pace == 0 is max velocity (throughput stress)."""
    import databento as db

    producer = FathomProducer()
    store = db.DBNStore.from_file(dbn_path)
    stats = {"snapshot": 0, "delta": 0, "trade": 0, "records": 0}
    prev_bids: dict[float, float] = {}
    prev_asks: dict[float, float] = {}
    seq = 0          # synthetic contiguous delta chain
    t0 = time.monotonic()

    for record in store:
        recv_ts_ns = time.monotonic_ns()   # LATENCY TRAP — at yield, pre-mapping
        stats["records"] += 1
        bids, asks = _levels(record)

        if stats["snapshot"] == 0:
            seq = 1
            await producer.publish(DATABENTO, md.OrderBookSnapshot(
                venue="databento", symbol="es", last_update_id=seq,
                bids=[md.PriceLevel(price=p, quantity=q) for p, q in bids.items()],
                asks=[md.PriceLevel(price=p, quantity=q) for p, q in asks.items()],
                event_ts_ns=record.ts_event, recv_ts_ns=recv_ts_ns,
            ), "snapshot")
            stats["snapshot"] += 1
        else:
            bid_up = _diff(prev_bids, bids)
            ask_up = _diff(prev_asks, asks)
            if bid_up or ask_up:
                seq += 1
                await producer.publish(DATABENTO, md.OrderBookDelta(
                    venue="databento", symbol="es",
                    first_update_id=seq, last_update_id=seq,
                    bid_updates=bid_up, ask_updates=ask_up,
                    event_ts_ns=record.ts_event, recv_ts_ns=recv_ts_ns,
                ), "delta")
                stats["delta"] += 1

        if record.action == "T":
            await producer.publish(DATABENTO, md.Trade(
                venue="databento", symbol="es",
                trade_id=stats["trade"] + 1,   # deterministic ordinal, see docstring
                price=record.price * PX_SCALE, quantity=float(record.size),
                is_buyer_maker=(record.side == "A"),  # ask-side aggressor sold
                event_ts_ns=record.ts_event, recv_ts_ns=recv_ts_ns,
            ), "trade")
            stats["trade"] += 1

        prev_bids, prev_asks = bids, asks
        if pace and stats["records"] % pace == 0:
            drift = stats["records"] / pace - (time.monotonic() - t0)
            if drift > 0:
                await asyncio.sleep(drift)   # hold the requested rate
        if stats["records"] % 2000 == 0:
            producer.poll()
            await asyncio.sleep(0)   # let delivery callbacks breathe

    producer.flush()
    elapsed = time.monotonic() - t0
    rate = stats["records"] / elapsed if elapsed else 0.0
    print(f"replay done: {stats}  {elapsed:.1f}s  {rate:,.0f} rec/s", flush=True)
    return stats


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--dbn", type=Path,
                   default=Path(os.environ.get("DBN_PATH", DEFAULT_DBN)))
    args = p.parse_args()
    start_http_server(int(os.environ.get("METRICS_PORT", "8005")))
    asyncio.run(replay(args.dbn, pace=int(os.environ.get("PACE", "0"))))
