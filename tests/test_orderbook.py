"""L1 unit tests — OrderBook reconstruction + gap policy (MSG_040 §2/§3)."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "proto"))

import marketdata_pb2 as md  # noqa: E402

from processor.orderbook import OrderBook  # noqa: E402


def _snap(uid=100, bids=((64200.0, 1.5), (64199.0, 3.0)),
          asks=((64201.0, 0.8), (64202.0, 2.0))):
    return md.OrderBookSnapshot(
        venue="binance", symbol="btcusdt", last_update_id=uid,
        bids=[md.PriceLevel(price=p, quantity=q) for p, q in bids],
        asks=[md.PriceLevel(price=p, quantity=q) for p, q in asks])


def _delta(first=0, last=0, bid_updates=(), ask_updates=()):
    return md.OrderBookDelta(
        venue="coinbase", symbol="btcusd", first_update_id=first, last_update_id=last,
        bid_updates=[md.PriceLevel(price=p, quantity=q) for p, q in bid_updates],
        ask_updates=[md.PriceLevel(price=p, quantity=q) for p, q in ask_updates])


def test_snapshot_clears_and_rewrites():
    b = OrderBook("binance", "btcusdt")
    b.apply_snapshot(_snap(uid=1, bids=((1.0, 1.0),), asks=((2.0, 1.0),)))
    b.apply_snapshot(_snap(uid=2))                 # full replace
    assert 1.0 not in b.bids                       # old state gone
    assert b.bids == {64200.0: 1.5, 64199.0: 3.0}
    assert b.synced and b.last_update_id == 2


def test_delta_mutates_and_qty_zero_deletes():
    b = OrderBook("coinbase", "btcusd")
    b.apply_snapshot(_snap(uid=0))                 # coinbase snapshots carry uid 0
    ok = b.apply_delta(_delta(bid_updates=((64200.0, 0.0), (64198.0, 5.0)),
                              ask_updates=((64201.0, 0.5),)))
    assert ok
    assert 64200.0 not in b.bids                   # qty==0 -> del (MSG_040 §2)
    assert b.bids[64198.0] == 5.0
    assert b.asks[64201.0] == 0.5


def test_delta_before_snapshot_rejected():
    b = OrderBook("coinbase", "btcusd")
    assert b.apply_delta(_delta(bid_updates=((1.0, 1.0),))) is False
    assert b.gap_count == 1 and not b.synced and not b.bids


def test_sequence_gap_drops_book():
    b = OrderBook("binance", "btcusdt")
    b.apply_snapshot(_snap(uid=100))
    ok = b.apply_delta(_delta(first=105, last=106, bid_updates=((1.0, 1.0),)))
    assert ok is False                             # 100 -> 105 is a gap
    assert b.gap_count == 1
    assert not b.synced and not b.bids             # state dropped until snapshot
    b.apply_snapshot(_snap(uid=200))               # recovery path
    assert b.synced


def test_stale_delta_ignored_contiguous_applied():
    b = OrderBook("binance", "btcusdt")
    b.apply_snapshot(_snap(uid=100))
    assert b.apply_delta(_delta(first=99, last=100)) is False   # already applied
    assert b.gap_count == 0                                     # stale != gap
    assert b.apply_delta(_delta(first=101, last=102,
                                bid_updates=((64198.0, 9.0),))) is True
    assert b.last_update_id == 102


def test_snapshot_regression_logged_but_applied():
    b = OrderBook("binance", "btcusdt")
    b.apply_snapshot(_snap(uid=100))
    b.apply_snapshot(_snap(uid=50))                # regressed — snapshot still wins
    assert b.gap_count == 1
    assert b.synced and b.last_update_id == 50


def test_top_n_and_crossed():
    b = OrderBook("coinbase", "btcusd")
    b.apply_snapshot(_snap(uid=0,
                           bids=((5.0, 1.0), (3.0, 1.0), (4.0, 1.0)),
                           asks=((6.0, 1.0), (8.0, 1.0), (7.0, 1.0))))
    bids, asks = b.top_n(2)
    assert [p for p, _ in bids] == [5.0, 4.0]      # desc
    assert [p for p, _ in asks] == [6.0, 7.0]      # asc
    assert b.is_crossed is False
    b.bids[9.0] = 1.0                              # force cross
    assert b.is_crossed is True


if __name__ == "__main__":
    for name, fn in sorted(globals().items()):
        if name.startswith("test_") and callable(fn):
            fn()
            print(f"PASS {name}")
