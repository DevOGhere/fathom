"""L2 contract test — Protobuf round-trip for every message type.

Serialize -> bytes -> deserialize -> assert byte-equality + field-equality
for all six marketdata messages, including nested repeated PriceLevel.

Runs under pytest (CI, L2 lane) or directly: `python tests/test_proto_roundtrip.py`.
"""
import sys
from pathlib import Path

# proto/ holds the generated marketdata_pb2; add it to the path for both
# direct execution and pytest collection.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "proto"))

import marketdata_pb2 as md  # noqa: E402


def _roundtrip(msg):
    """Serialize, re-parse into a fresh instance, return the clone + raw bytes."""
    raw = msg.SerializeToString()
    clone = type(msg)()
    clone.ParseFromString(raw)
    return clone, raw


def test_trade():
    m = md.Trade(
        venue="binance", symbol="btcusdt", trade_id=987654321,
        price=64200.55, quantity=0.0123, is_buyer_maker=True,
        event_ts_ns=1_718_150_400_123_456_789, recv_ts_ns=42_000_000_001,
    )
    clone, raw = _roundtrip(m)
    assert clone == m
    assert clone.SerializeToString() == raw


def test_price_level():
    m = md.PriceLevel(price=64200.50, quantity=1.75)
    clone, _ = _roundtrip(m)
    assert clone == m


def test_order_book_snapshot():
    m = md.OrderBookSnapshot(
        venue="binance", symbol="btcusdt", last_update_id=55_123_456,
        bids=[md.PriceLevel(price=64200.0, quantity=1.5),
              md.PriceLevel(price=64199.5, quantity=3.2)],
        asks=[md.PriceLevel(price=64200.5, quantity=0.8),
              md.PriceLevel(price=64201.0, quantity=2.1)],
        event_ts_ns=1_718_150_400_000_000_000, recv_ts_ns=42_000_000_002,
    )
    clone, _ = _roundtrip(m)
    assert clone == m
    assert len(clone.bids) == 2 and len(clone.asks) == 2
    assert clone.bids[0].price == 64200.0  # nested PriceLevel survives round-trip


def test_order_book_delta():
    m = md.OrderBookDelta(
        venue="binance", symbol="btcusdt",
        first_update_id=55_123_457, last_update_id=55_123_460,
        bid_updates=[md.PriceLevel(price=64200.0, quantity=0.0)],  # qty=0 = delete
        ask_updates=[md.PriceLevel(price=64201.0, quantity=5.0)],
        event_ts_ns=1_718_150_400_500_000_000, recv_ts_ns=42_000_000_003,
    )
    clone, _ = _roundtrip(m)
    assert clone == m
    assert clone.bid_updates[0].quantity == 0.0  # zero-qty delete signal preserved


def test_derived_features():
    m = md.DerivedFeatures(
        venue="binance", symbol="btcusdt", derived_at_ns=42_000_000_004,
        mid_price=64200.25, microprice=64200.31, obi_top1=0.42, obi_top5=-0.13,
        effective_spread=1.1, best_bid=64200.0, best_ask=64200.5,
        best_bid_qty=1.5, best_ask_qty=0.8,
        recv_ts_ns=42_000_000_005, store_ts_ns=42_000_000_006,
    )
    clone, _ = _roundtrip(m)
    assert clone == m


def test_ohlcv_bar():
    m = md.OHLCVBar(
        venue="binance", symbol="btcusdt", bar_open_ts_ns=1_718_150_400_000_000_000,
        bar_seconds=60, open=64100.0, high=64300.0, low=64050.0, close=64200.0,
        volume=128.45, trade_count=3412,
    )
    clone, _ = _roundtrip(m)
    assert clone == m


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in tests:
        t()
        print(f"PASS {t.__name__}")
    print(f"\nAll {len(tests)} round-trip contract tests passed.")
