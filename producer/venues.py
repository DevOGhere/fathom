"""Venue adapters — the only venue-specific code in the producer.

Each Venue bundles its connection details + a `parse` function that turns one
raw WS JSON frame into a (protobuf message, type-label) pair, or None to drop
it. The producer core is venue-neutral: it connects, stamps recv_ts_ns,
calls parse, and publishes by proto type. Adding a venue = adding a Venue here,
no core change (the master-plan "venue-agnostic" claim, made concrete).

Field mappings are anchored to the empirical probe captures
(scripts/probe_binance.py, scripts/probe_coinbase.py).
"""
from __future__ import annotations

import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "proto"))
import marketdata_pb2 as md  # noqa: E402

from producer.normalize import binance_ms_to_ns, coinbase_iso_to_ns  # noqa: E402

# parse: (raw_json_msg, recv_ts_ns) -> (proto_msg, type_label) | None
ParseFn = Callable[[dict, int], "tuple | None"]


@dataclass(frozen=True)
class Venue:
    name: str            # "binance", "coinbase"
    symbol: str          # normalized: "btcusdt", "btcusd"
    ws_url: str
    topic: str
    parse: ParseFn
    subscribe: dict | None = None   # JSON sent once after connect (Coinbase)
    max_size: int | None = None     # WS frame cap; Coinbase snapshot is >1 MiB


# --- Binance -----------------------------------------------------------------
# Streams multiplexed in the URL: depth20@100ms (partial book snapshot, NO
# exchange ts) + trade (carries `T` ms). Frame shape: {"stream","data"}.
def _binance_parse(msg: dict, recv_ts_ns: int):
    stream = msg.get("stream", "")
    data = msg.get("data")
    if data is None:
        return None
    if "@depth20" in stream:
        return md.OrderBookSnapshot(
            venue="binance", symbol="btcusdt",
            last_update_id=int(data["lastUpdateId"]),
            bids=[md.PriceLevel(price=float(p), quantity=float(q)) for p, q in data["bids"]],
            asks=[md.PriceLevel(price=float(p), quantity=float(q)) for p, q in data["asks"]],
            event_ts_ns=0,  # depth20 carries no exchange timestamp
            recv_ts_ns=recv_ts_ns,
        ), "snapshot"
    if stream.endswith("@trade"):
        return md.Trade(
            venue="binance", symbol="btcusdt",
            trade_id=int(data["t"]), price=float(data["p"]), quantity=float(data["q"]),
            is_buyer_maker=bool(data["m"]),
            event_ts_ns=binance_ms_to_ns(data["T"]), recv_ts_ns=recv_ts_ns,
        ), "trade"
    return None


# --- Coinbase ----------------------------------------------------------------
# Exchange (ex-Pro) public feed. Emits snapshot (full book) + l2update (deltas,
# size=0 = delete) + match/last_match (trades). All carry an ISO `time`.
def _coinbase_parse(msg: dict, recv_ts_ns: int):
    mtype = msg.get("type")
    if mtype == "snapshot":
        return md.OrderBookSnapshot(
            venue="coinbase", symbol="btcusd", last_update_id=0,  # no numeric id on CB snapshot
            bids=[md.PriceLevel(price=float(p), quantity=float(q)) for p, q in msg["bids"]],
            asks=[md.PriceLevel(price=float(p), quantity=float(q)) for p, q in msg["asks"]],
            event_ts_ns=coinbase_iso_to_ns(msg["time"]), recv_ts_ns=recv_ts_ns,
        ), "snapshot"
    if mtype == "l2update":
        bids, asks = [], []
        for side, price, size in msg["changes"]:
            (bids if side == "buy" else asks).append(
                md.PriceLevel(price=float(price), quantity=float(size)))  # size 0 = delete
        return md.OrderBookDelta(
            venue="coinbase", symbol="btcusd", first_update_id=0, last_update_id=0,
            bid_updates=bids, ask_updates=asks,
            event_ts_ns=coinbase_iso_to_ns(msg["time"]), recv_ts_ns=recv_ts_ns,
        ), "delta"
    if mtype in ("match", "last_match"):
        return md.Trade(
            venue="coinbase", symbol="btcusd",
            trade_id=int(msg["trade_id"]), price=float(msg["price"]),
            quantity=float(msg["size"]),
            is_buyer_maker=(msg["side"] == "buy"),  # CB side = maker's side
            event_ts_ns=coinbase_iso_to_ns(msg["time"]), recv_ts_ns=recv_ts_ns,
        ), "trade"
    return None  # subscriptions ack, heartbeat, errors handled/dropped by core


BINANCE = Venue(
    name="binance", symbol="btcusdt",
    ws_url="wss://stream.binance.com:9443/stream?streams=btcusdt@depth20@100ms/btcusdt@trade",
    topic="market.raw.binance.btcusdt", parse=_binance_parse,
)

COINBASE = Venue(
    name="coinbase", symbol="btcusd",
    ws_url="wss://ws-feed.exchange.coinbase.com",
    topic="market.raw.coinbase.btcusd", parse=_coinbase_parse,
    subscribe={"type": "subscribe", "product_ids": ["BTC-USD"],
               "channels": ["level2_batch", "matches"]},
    max_size=16 * 2 ** 20,
)

ALL: tuple[Venue, ...] = (BINANCE, COINBASE)
