"""Timestamp normalization at ingest — the single point where venue-native
units become nanoseconds (the proto's unit of record).

Phase-0 Day-2 finding locked the unit matrix: Binance trades carry `T` in
**milliseconds** (13-digit), Tardis replays µs (16-digit), Databento ns
(native). This module is the Binance ms→ns leg; the others land when their
producers do. Kept as a pure, dependency-free function so the L1.5 unit test
can anchor it against an empirical 13→19-digit example with no I/O.
"""


def binance_ms_to_ns(ms_ts: int | str) -> int:
    """Binance event timestamp (ms since epoch) -> ns since epoch.

    Binance sends `T`/`E` as integer milliseconds (sometimes as a JSON number,
    sometimes string). Coerce to int, then scale by 1e6 with no float math —
    `* 1_000_000` on an int stays exact (float would lose precision past 2^53).
    """
    return int(ms_ts) * 1_000_000
