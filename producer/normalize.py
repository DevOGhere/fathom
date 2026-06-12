"""Timestamp normalization at ingest — the single point where venue-native
units become nanoseconds (the proto's unit of record).

Phase-0 Day-2 finding locked the unit matrix: Binance trades carry `T` in
**milliseconds** (13-digit), Tardis replays µs (16-digit), Databento ns
(native). This module is the Binance ms→ns leg; the others land when their
producers do. Kept as a pure, dependency-free function so the L1.5 unit test
can anchor it against an empirical 13→19-digit example with no I/O.
"""


from datetime import datetime, timezone

_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def binance_ms_to_ns(ms_ts: int | str) -> int:
    """Binance event timestamp (ms since epoch) -> ns since epoch.

    Binance sends `T`/`E` as integer milliseconds (sometimes as a JSON number,
    sometimes string). Coerce to int, then scale by 1e6 with no float math —
    `* 1_000_000` on an int stays exact (float would lose precision past 2^53).
    """
    return int(ms_ts) * 1_000_000


def binance_ts_to_ns(ts: int | str) -> int:
    """Binance event timestamp -> ns, unit-aware (Phase-3 Tardis finding).

    Live Binance sends `E`/`T` as 13-digit MILLISECONDS; tardis-machine
    replays the same fields as 16-digit MICROSECONDS (probed empirically,
    scripts/probe_tardis_ws.py: E=1780272000140602). The replay-parity
    contract routes both sources through the same parser, so the unit decision
    must live here: >= 1e14 is µs (ms won't reach 1e14 until year 5138), else
    ms. Integer scaling only — no float math.
    """
    ts = int(ts)
    return ts * 1_000 if ts >= 100_000_000_000_000 else ts * 1_000_000


def coinbase_iso_to_ns(iso_ts: str) -> int:
    """Coinbase event timestamp (ISO-8601 string, µs precision) -> ns.

    e.g. '2026-06-12T01:48:21.979511Z'. Computed via integer timedelta (NOT
    float .timestamp(), which loses sub-µs resolution at epoch magnitude) so
    the µs->ns scaling stays exact. Returns ns since the Unix epoch.
    """
    dt = datetime.fromisoformat(iso_ts.replace("Z", "+00:00"))
    delta = dt - _EPOCH
    return ((delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds) * 1_000
