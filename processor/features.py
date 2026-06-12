"""Microstructure feature math — pure functions, master-plan formulas verbatim.

    microprice       = (bid_p * ask_q + ask_p * bid_q) / (bid_q + ask_q)
    OBI (top-N)      = (sum bid_qty - sum ask_qty) / (sum bid_qty + sum ask_qty)
    effective spread = 2 * |trade_price - mid|          (None if no recent trade)

All float64 (locked Phase-0 decision: no Decimal in the hot path). No raw
float == anywhere; tests use pytest.approx.
"""
from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class FeatureSet:
    mid_price: float
    microprice: float
    obi_top1: float
    obi_top5: float
    effective_spread: float | None    # None when no recent trade (DB Nullable)
    best_bid: float
    best_ask: float
    best_bid_qty: float
    best_ask_qty: float


def obi(bids: list[tuple[float, float]], asks: list[tuple[float, float]]) -> float:
    """Order book imbalance over the given levels. 0.0 on empty/degenerate."""
    bid_qty = sum(q for _, q in bids)
    ask_qty = sum(q for _, q in asks)
    total = bid_qty + ask_qty
    return (bid_qty - ask_qty) / total if total > 0.0 else 0.0


def compute(book, last_trade_price: float | None) -> FeatureSet | None:
    """Full feature set from a synced book. None when either side is empty
    (features on a one-sided book are meaningless — skip the emit)."""
    bids, asks = book.top_n(5)
    if not bids or not asks:
        return None

    best_bid, best_bid_qty = bids[0]
    best_ask, best_ask_qty = asks[0]
    mid = (best_bid + best_ask) / 2.0

    denom = best_bid_qty + best_ask_qty
    micro = ((best_bid * best_ask_qty + best_ask * best_bid_qty) / denom
             if denom > 0.0 else mid)

    eff = 2.0 * abs(last_trade_price - mid) if last_trade_price is not None else None

    return FeatureSet(
        mid_price=mid,
        microprice=micro,
        obi_top1=obi(bids[:1], asks[:1]),
        obi_top5=obi(bids, asks),
        effective_spread=eff,
        best_bid=best_bid, best_ask=best_ask,
        best_bid_qty=best_bid_qty, best_ask_qty=best_ask_qty,
    )
