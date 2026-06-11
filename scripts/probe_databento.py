"""Day 2 probe: Databento ES MBP-10 — cost-check first, then tiny sample.

Recon only. Checks the quote BEFORE pulling (credit discipline: $125 total,
capstone pull comes later in Phase 3). Sample: 5 minutes of ES front-month
MBP-10 during RTH — enough to verify schema, near-zero cost.

Usage: .venv/bin/python scripts/probe_databento.py [--pull]
Without --pull: prints cost quote only. With --pull: downloads if quote < $0.50.
Output: data/raw/databento_es_sample.dbn.zst + schema dump to stdout
"""

import argparse
import os
from pathlib import Path

import databento as db

DATASET = "GLBX.MDP3"
SCHEMA = "mbp-10"
SYMBOL = "ES.c.0"           # continuous front month, parent symbology
STYPE = "continuous"
START = "2026-06-09T14:00"  # Tuesday, RTH, normal liquidity
END = "2026-06-09T14:05"
OUT = Path(__file__).resolve().parent.parent / "data" / "raw" / "databento_es_sample.dbn.zst"


def main(pull: bool) -> None:
    key = os.environ.get("DATABENTO_API_KEY")
    if not key:
        raise SystemExit("DATABENTO_API_KEY not in environment (source .env)")
    client = db.Historical(key)

    cost = client.metadata.get_cost(
        dataset=DATASET, symbols=[SYMBOL], stype_in=STYPE,
        schema=SCHEMA, start=START, end=END,
    )
    print(f"quote: ${cost:.4f} for {SYMBOL} {SCHEMA} {START}->{END}")

    if not pull:
        print("dry run — rerun with --pull to download")
        return
    if cost > 0.50:
        raise SystemExit(f"quote ${cost:.4f} exceeds probe budget $0.50 — narrow the window")

    OUT.parent.mkdir(parents=True, exist_ok=True)
    data = client.timeseries.get_range(
        dataset=DATASET, symbols=[SYMBOL], stype_in=STYPE,
        schema=SCHEMA, start=START, end=END,
    )
    data.to_file(OUT)
    df = data.to_df()
    print(f"records: {len(df)}, file: {OUT} ({OUT.stat().st_size} bytes)")
    print("columns:", list(df.columns))
    print(df[["ts_event", "action", "side", "price", "size", "sequence"]].head(5).to_string())


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--pull", action="store_true")
    main(p.parse_args().pull)
