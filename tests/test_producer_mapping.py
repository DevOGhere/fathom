"""L2 contract test — raw Binance JSON payload -> proto mapping (no network).

Pins the producer's field-mapping shape so a Binance payload-key rename or a
unit slip is caught in CI, not in a live stream. Uses captured-shape fixtures
matching the Day-2 data-formats.md documentation. Serializer/Kafka I/O is out
of scope here (that's the round-trip + integration lanes).
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "proto"))

from producer.producer import _to_snapshot, _to_trade  # noqa: E402

RECV = 42_000_000_000  # arbitrary monotonic stamp


def test_trade_mapping():
    data = {  # btcusdt@trade payload (data-formats.md)
        "e": "trade", "E": 1_718_150_400_123, "s": "BTCUSDT",
        "t": 987654321, "p": "64200.55", "q": "0.01230000",
        "T": 1_718_150_400_120, "m": True,
    }
    t = _to_trade(data, RECV)
    assert t.venue == "binance" and t.symbol == "btcusdt"
    assert t.trade_id == 987654321
    assert t.price == 64200.55 and t.quantity == 0.0123
    assert t.is_buyer_maker is True
    assert t.event_ts_ns == 1_718_150_400_120_000_000  # T(ms) -> ns
    assert t.recv_ts_ns == RECV


def test_snapshot_mapping_no_event_ts():
    data = {  # btcusdt@depth20 payload — lastUpdateId only, no timestamp
        "lastUpdateId": 55_123_456,
        "bids": [["64200.00", "1.50000"], ["64199.50", "3.20000"]],
        "asks": [["64200.50", "0.80000"], ["64201.00", "2.10000"]],
    }
    s = _to_snapshot(data, RECV)
    assert s.last_update_id == 55_123_456
    assert len(s.bids) == 2 and len(s.asks) == 2
    assert s.bids[0].price == 64200.0 and s.bids[0].quantity == 1.5
    assert s.asks[1].price == 64201.0
    assert s.event_ts_ns == 0     # depth20 carries no exchange ts (decision C)
    assert s.recv_ts_ns == RECV


if __name__ == "__main__":
    for name, fn in sorted(globals().items()):
        if name.startswith("test_") and callable(fn):
            fn()
            print(f"PASS {name}")
