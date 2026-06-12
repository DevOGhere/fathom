"""L1 unit tests — feature math vs hand-computed values (master-plan formulas).

No raw float == (Phase-0 decision): pytest.approx(rel=1e-9) throughout.
"""
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "proto"))

import marketdata_pb2 as md  # noqa: E402

from processor.features import compute, obi  # noqa: E402
from processor.orderbook import OrderBook  # noqa: E402

APPROX = lambda x: pytest.approx(x, rel=1e-9)  # noqa: E731


def _book():
    b = OrderBook("binance", "btcusdt")
    b.apply_snapshot(md.OrderBookSnapshot(
        venue="binance", symbol="btcusdt", last_update_id=1,
        bids=[md.PriceLevel(price=100.0, quantity=2.0),
              md.PriceLevel(price=99.0, quantity=3.0)],
        asks=[md.PriceLevel(price=101.0, quantity=4.0),
              md.PriceLevel(price=102.0, quantity=1.0)]))
    return b


def test_mid_and_microprice():
    fs = compute(_book(), last_trade_price=None)
    assert fs.mid_price == APPROX(100.5)                  # (100+101)/2
    # micro = (bid_p*ask_q + ask_p*bid_q)/(bid_q+ask_q) = (100*4 + 101*2)/6
    assert fs.microprice == APPROX(602.0 / 6.0)
    assert fs.best_bid == APPROX(100.0) and fs.best_ask == APPROX(101.0)
    assert fs.best_bid_qty == APPROX(2.0) and fs.best_ask_qty == APPROX(4.0)


def test_obi():
    fs = compute(_book(), last_trade_price=None)
    assert fs.obi_top1 == APPROX((2.0 - 4.0) / 6.0)       # (b-a)/(b+a) top-1
    assert fs.obi_top5 == APPROX((5.0 - 5.0) / 10.0)      # totals 5 vs 5 -> 0
    assert obi([], []) == 0.0                              # degenerate -> 0


def test_effective_spread():
    fs = compute(_book(), last_trade_price=100.2)
    assert fs.effective_spread == APPROX(2.0 * abs(100.2 - 100.5))
    assert compute(_book(), last_trade_price=None).effective_spread is None


def test_one_sided_book_skipped():
    b = OrderBook("coinbase", "btcusd")
    b.apply_snapshot(md.OrderBookSnapshot(
        venue="coinbase", symbol="btcusd", last_update_id=0,
        bids=[md.PriceLevel(price=100.0, quantity=1.0)], asks=[]))
    assert compute(b, None) is None


def test_microprice_zero_qty_fallback():
    b = OrderBook("coinbase", "btcusd")
    b.apply_snapshot(md.OrderBookSnapshot(
        venue="coinbase", symbol="btcusd", last_update_id=0,
        bids=[md.PriceLevel(price=100.0, quantity=0.0)],
        asks=[md.PriceLevel(price=101.0, quantity=0.0)]))
    fs = compute(b, None)
    assert fs.microprice == APPROX(fs.mid_price)           # degenerate -> mid


if __name__ == "__main__":
    for name, fn in sorted(globals().items()):
        if name.startswith("test_") and callable(fn):
            fn()
            print(f"PASS {name}")
