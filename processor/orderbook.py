"""In-memory L2 order book — one instance per (venue, symbol).

AUDITOR constraints (MSG_040): fast primitives — dict[float, float] price->qty;
snapshot clears + rewrites; delta mutates; qty == 0.0 deletes the level; gap ->
critical warning + state drop until next snapshot.

Gap detection is bounded by what Phase 1 producers emit (MSG_041, acknowledged
limitation): Binance depth20 = snapshots only -> lastUpdateId monotonicity;
Coinbase l2update carries no sequence ids -> delta-before-snapshot guard.
The full U/u chain validation slot exists (apply_delta checks ids when
present) and activates in Phase 3 when Tardis replay supplies diff-depth ids.
"""
from __future__ import annotations

import heapq
import logging

log = logging.getLogger("fathom.orderbook")


class OrderBook:
    def __init__(self, venue: str, symbol: str) -> None:
        self.venue = venue
        self.symbol = symbol
        self.bids: dict[float, float] = {}
        self.asks: dict[float, float] = {}
        self.last_update_id = 0
        self.synced = False          # False until a snapshot lands
        self.gap_count = 0           # lifetime gaps detected (Prometheus-scraped)

    # -- mutations -------------------------------------------------------------
    def apply_snapshot(self, snapshot) -> bool:
        """Replace the whole book. Returns True if state mutated (always,
        unless the snapshot regresses — which is itself logged as a gap but
        still applied: a snapshot is authoritative by definition)."""
        if (self.synced and snapshot.last_update_id
                and snapshot.last_update_id <= self.last_update_id):
            self.gap_count += 1
            log.critical(
                "GAP %s/%s: snapshot lastUpdateId regressed %d -> %d; replacing anyway",
                self.venue, self.symbol, self.last_update_id, snapshot.last_update_id)
        self.bids = {lv.price: lv.quantity for lv in snapshot.bids}
        self.asks = {lv.price: lv.quantity for lv in snapshot.asks}
        self.last_update_id = snapshot.last_update_id
        self.synced = True
        return True

    def apply_delta(self, delta) -> bool:
        """Mutate the book. Returns False (and drops state) on gap / pre-sync.

        Sequence check only when the venue supplies ids (first_update_id > 0);
        Coinbase zeroes them -> contiguity is the WS contract, our guard is
        the pre-snapshot reject.
        """
        if not self.synced:
            self.gap_count += 1
            log.critical("GAP %s/%s: delta before snapshot — dropped, awaiting sync",
                         self.venue, self.symbol)
            return False
        if delta.first_update_id and self.last_update_id:
            if delta.first_update_id > self.last_update_id + 1:
                self.gap_count += 1
                log.critical(
                    "GAP %s/%s: sequence gap %d -> %d; book dropped until next snapshot",
                    self.venue, self.symbol, self.last_update_id, delta.first_update_id)
                self.reset()
                return False
            if delta.last_update_id <= self.last_update_id:
                return False        # stale replay of an already-applied delta

        for lv in delta.bid_updates:
            if lv.quantity == 0.0:
                self.bids.pop(lv.price, None)   # qty 0 = delete (MSG_040 §2)
            else:
                self.bids[lv.price] = lv.quantity
        for lv in delta.ask_updates:
            if lv.quantity == 0.0:
                self.asks.pop(lv.price, None)
            else:
                self.asks[lv.price] = lv.quantity
        if delta.last_update_id:
            self.last_update_id = delta.last_update_id
        return True

    def reset(self) -> None:
        """Drop state (gap path) — book unusable until the next snapshot."""
        self.bids.clear()
        self.asks.clear()
        self.synced = False

    # -- queries ---------------------------------------------------------------
    def top_n(self, n: int = 5) -> tuple[list[tuple[float, float]], list[tuple[float, float]]]:
        """(top-n bids desc, top-n asks asc) as (price, qty) pairs."""
        bids = heapq.nlargest(n, self.bids.items())
        asks = heapq.nsmallest(n, self.asks.items())
        return bids, asks

    @property
    def is_crossed(self) -> bool:
        """Sanity probe: best_bid >= best_ask = corrupt state."""
        if not self.bids or not self.asks:
            return False
        return max(self.bids) >= min(self.asks)
