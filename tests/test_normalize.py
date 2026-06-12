"""L1.5 unit test — Binance ms->ns normalization, the locked unit-matrix anchor.

Phase-0 Day-2 empirically pinned: Binance trades carry `T` as 13-digit ms.
The proto records ns. This guards the single conversion point against the
classic off-by-1000x ingest bug (ms treated as µs, or vice versa).
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from producer.normalize import binance_ms_to_ns, coinbase_iso_to_ns  # noqa: E402


def test_ms_to_ns_empirical_anchor():
    # Day-2 sample: 13-digit ms -> exact 19-digit ns (x 1e6, no float drift).
    assert binance_ms_to_ns(1_718_150_400_123) == 1_718_150_400_123_000_000


def test_ms_to_ns_accepts_string():
    # Binance sometimes sends the field as a JSON string.
    assert binance_ms_to_ns("1718150400123") == 1_718_150_400_123_000_000


def test_ms_to_ns_is_exact_past_2pow53():
    # int math stays exact where float (2^53 ~ 9.0e15) would have lost precision.
    ms = 1_999_999_999_999
    assert binance_ms_to_ns(ms) == ms * 1_000_000


def test_coinbase_iso_to_ns_us_precision():
    # Probe sample: ISO µs string -> ns (x1000), exact via integer timedelta.
    assert coinbase_iso_to_ns("2026-06-12T01:48:21.979511Z") == 1_781_228_901_979_511_000


def test_coinbase_iso_to_ns_handles_offset_form():
    # Same instant written with an explicit +00:00 offset must match the Z form.
    assert (coinbase_iso_to_ns("2026-06-12T01:48:21.979511Z")
            == coinbase_iso_to_ns("2026-06-12T01:48:21.979511+00:00"))


if __name__ == "__main__":
    for name, fn in sorted(globals().items()):
        if name.startswith("test_"):
            fn()
            print(f"PASS {name}")
