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

from producer.normalize import binance_ts_to_ns, coinbase_iso_to_ns  # noqa: E402

# parse: (raw_json_msg, recv_ts_ns) -> (proto_msg, type_label) | None
ParseFn = Callable[[dict, int], "tuple | None"]
# bootstrap: (recv_ts_ns) -> (proto_msg, type_label) | None — published once
# after connect, BEFORE the stream (Tardis snapshot-first sync, MSG_052/053).
BootstrapFn = Callable[[int], "tuple | None"]


@dataclass(frozen=True)
class Venue:
    name: str            # "binance", "coinbase", "binance-replay", "databento"
    symbol: str          # normalized: "btcusdt", "btcusd", "es"
    ws_url: str
    topic: str
    parse: ParseFn
    subscribe: dict | None = None   # JSON sent once after connect (Coinbase/Tardis)
    max_size: int | None = None     # WS frame cap; Coinbase snapshot is >1 MiB
    bootstrap: BootstrapFn | None = None  # pre-stream sync message (replay venues)
    one_shot: bool = False          # replay venues: WS close = window done, exit


# --- Binance -----------------------------------------------------------------
# Streams multiplexed in the URL: depth20@100ms (partial book snapshot, NO
# exchange ts) + trade (carries `T` ms live / µs via Tardis — normalize is
# unit-aware). Frame shape: {"stream","data"}. The diff-depth branch
# (depthUpdate, U/u sequence ids) only ever arrives via Tardis replay — live
# Phase-1 subscribes depth20 — and is what wakes the processor's dormant
# U/u-chain gap detection (orderbook.py). Anchored to probe captures
# (probe_binance.py live, probe_tardis_ws.py replay).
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
    if data.get("e") == "depthUpdate":  # diff-depth: absolute qty, 0 = delete
        return md.OrderBookDelta(
            venue="binance", symbol="btcusdt",
            first_update_id=int(data["U"]), last_update_id=int(data["u"]),
            bid_updates=[md.PriceLevel(price=float(p), quantity=float(q)) for p, q in data["b"]],
            ask_updates=[md.PriceLevel(price=float(p), quantity=float(q)) for p, q in data["a"]],
            event_ts_ns=binance_ts_to_ns(data["E"]), recv_ts_ns=recv_ts_ns,
        ), "delta"
    if stream.endswith("@trade"):
        return md.Trade(
            venue="binance", symbol="btcusdt",
            trade_id=int(data["t"]), price=float(data["p"]), quantity=float(data["q"]),
            is_buyer_maker=bool(data["m"]),
            event_ts_ns=binance_ts_to_ns(data["T"]), recv_ts_ns=recv_ts_ns,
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


def _relabel(parse: ParseFn, venue_name: str) -> ParseFn:
    """Wrap a parse fn so emitted messages carry a distinct venue label.

    Replay parity (M3) means the PARSE LOGIC is byte-identical to live — this
    wrapper only renames the venue on the way out so replayed rows never
    pollute live-venue data in the stores, and evidence queries can target
    `WHERE venue='binance-replay'`. The processor keys books on (venue,
    symbol), so the relabel also keeps replay books separate from live ones.
    """
    def wrapped(msg: dict, recv_ts_ns: int):
        parsed = parse(msg, recv_ts_ns)
        if parsed is None:
            return None
        pb, label = parsed
        pb.venue = venue_name
        return pb, label
    return wrapped


def tardis_binance_replay(replay_from: str, replay_to: str,
                          tardis_http: str, tardis_ws: str) -> Venue:
    """Historical Binance through the SAME parser via tardis-machine.

    /ws-replay impersonates the live Binance WS API: connect, send the native
    SUBSCRIBE frame, receive the same {"stream","data"} wrap as production
    (probed: scripts/probe_tardis_ws.py). diff-depth (depthUpdate) carries
    U/u ids -> processor gap detection goes live.

    Snapshot-first sync (AUDITOR MSG_052 c1, conceded MSG_053): `bootstrap`
    fetches one normalized book_snapshot_10 over HTTP at the replay window
    start and synthesizes an OrderBookSnapshot, so resting liquidity exists
    before the first delta. The snapshot carries no Binance lastUpdateId
    (normalized feed) -> id 0; the U/u chain self-arms from the first
    id-bearing delta onward.
    """
    import json as _json
    import urllib.parse as _up
    import urllib.request as _ur

    def _bootstrap(recv_ts_ns: int):
        opts = _json.dumps({
            "exchange": "binance", "symbols": ["BTCUSDT"],
            "from": replay_from, "to": replay_to,
            "dataTypes": ["book_snapshot_10_100ms"],
        })
        url = f"{tardis_http}/replay-normalized?options=" + _up.quote(opts)
        with _ur.urlopen(url, timeout=120) as resp:
            snap = _json.loads(resp.readline())
        return md.OrderBookSnapshot(
            venue="binance-replay", symbol="btcusdt", last_update_id=0,
            bids=[md.PriceLevel(price=b["price"], quantity=b["amount"]) for b in snap["bids"]],
            asks=[md.PriceLevel(price=a["price"], quantity=a["amount"]) for a in snap["asks"]],
            event_ts_ns=coinbase_iso_to_ns(snap["timestamp"]),  # ISO-8601 µs, same codec
            recv_ts_ns=recv_ts_ns,
        ), "snapshot"

    return Venue(
        name="binance-replay", symbol="btcusdt",
        ws_url=(f"{tardis_ws}/ws-replay?exchange=binance"
                f"&from={_up.quote(replay_from)}&to={_up.quote(replay_to)}"),
        topic="market.raw.binance-replay.btcusdt",
        parse=_relabel(_binance_parse, "binance-replay"),
        subscribe={"method": "SUBSCRIBE",
                   "params": ["btcusdt@depth@100ms", "btcusdt@trade"], "id": 1},
        max_size=16 * 2 ** 20,
        bootstrap=_bootstrap,
        one_shot=True,
    )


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
