"""L2 contract test — raw venue JSON payload -> proto mapping (no network).

Pins each venue adapter's field-mapping so a payload-key rename or unit slip
is caught in CI, not in a live stream. Fixtures match the Day-? probe captures
(scripts/probe_binance.py, scripts/probe_coinbase.py). Serializer/Kafka I/O is
out of scope here.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "proto"))

from producer.venues import _binance_parse, _coinbase_parse  # noqa: E402

RECV = 42_000_000_000  # arbitrary monotonic stamp


# --- Binance -----------------------------------------------------------------
def test_binance_trade():
    msg = {"stream": "btcusdt@trade", "data": {
        "e": "trade", "E": 1_718_150_400_123, "s": "BTCUSDT",
        "t": 987654321, "p": "64200.55", "q": "0.01230000",
        "T": 1_718_150_400_120, "m": True}}
    pb, typ = _binance_parse(msg, RECV)
    assert typ == "trade"
    assert pb.venue == "binance" and pb.symbol == "btcusdt"
    assert pb.trade_id == 987654321 and pb.price == 64200.55 and pb.quantity == 0.0123
    assert pb.is_buyer_maker is True
    assert pb.event_ts_ns == 1_718_150_400_120_000_000  # T(ms) -> ns
    assert pb.recv_ts_ns == RECV


def test_binance_snapshot_no_event_ts():
    msg = {"stream": "btcusdt@depth20@100ms", "data": {
        "lastUpdateId": 55_123_456,
        "bids": [["64200.00", "1.50000"], ["64199.50", "3.20000"]],
        "asks": [["64200.50", "0.80000"], ["64201.00", "2.10000"]]}}
    pb, typ = _binance_parse(msg, RECV)
    assert typ == "snapshot"
    assert pb.last_update_id == 55_123_456
    assert len(pb.bids) == 2 and len(pb.asks) == 2
    assert pb.bids[0].price == 64200.0 and pb.bids[0].quantity == 1.5
    assert pb.event_ts_ns == 0    # depth20 carries no exchange ts
    assert pb.recv_ts_ns == RECV


# --- Coinbase ----------------------------------------------------------------
def test_coinbase_snapshot():
    msg = {"type": "snapshot", "product_id": "BTC-USD",
           "bids": [["63340.00", "0.5"]], "asks": [["63345.58", "0.00121025"]],
           "time": "2026-06-12T01:48:21.979511Z"}
    pb, typ = _coinbase_parse(msg, RECV)
    assert typ == "snapshot"
    assert pb.venue == "coinbase" and pb.symbol == "btcusd"
    assert pb.bids[0].price == 63340.0 and pb.asks[0].quantity == 0.00121025
    assert pb.event_ts_ns == 1_781_228_901_979_511_000  # ISO µs -> ns
    assert pb.recv_ts_ns == RECV


def test_coinbase_l2update_to_delta():
    msg = {"type": "l2update", "product_id": "BTC-USD", "changes": [
        ["buy", "63340.00", "0.02949677"],
        ["sell", "63350.00", "0.00000000"]],  # size 0 = delete
        "time": "2026-06-12T01:48:22.823838Z"}
    pb, typ = _coinbase_parse(msg, RECV)
    assert typ == "delta"
    assert len(pb.bid_updates) == 1 and len(pb.ask_updates) == 1
    assert pb.bid_updates[0].price == 63340.0
    assert pb.ask_updates[0].quantity == 0.0   # delete preserved
    assert pb.recv_ts_ns == RECV


def test_coinbase_match_to_trade():
    msg = {"type": "match", "trade_id": 1036828967, "side": "buy",
           "size": "0.00000007", "price": "63344.25", "product_id": "BTC-USD",
           "sequence": 130440502488, "time": "2026-06-12T01:48:22.823838Z"}
    pb, typ = _coinbase_parse(msg, RECV)
    assert typ == "trade"
    assert pb.trade_id == 1036828967 and pb.price == 63344.25
    assert pb.is_buyer_maker is True   # CB side == "buy" -> buyer is maker


def test_coinbase_control_frame_dropped():
    assert _coinbase_parse({"type": "subscriptions", "channels": []}, RECV) is None


if __name__ == "__main__":
    for name, fn in sorted(globals().items()):
        if name.startswith("test_") and callable(fn):
            fn()
            print(f"PASS {name}")
