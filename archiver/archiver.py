"""Parquet archival — raw Kafka topics -> compressed columnar files for
offline quant access (Phase 3 item A3, plan gated MSG_050/052/053).

Standalone process, OWN consumer group (`fathom-archiver`) so archival lag
never backpressures the feature pipeline. Subscribes `^market\\.raw\\..*`
(regex — future venues are archived for free), decodes the Confluent wire
frame with processor.wire (same router the processor trusts), and buffers
typed rows per (topic, message-type).

Durability contract (AUDITOR MSG_052 c3, conceded + hardened MSG_053):
  - `enable.auto.commit` OFF. Offsets are committed ONLY after the parquet
    file holding those records is fully on disk: write `.tmp` -> fsync ->
    atomic rename -> commit. A crash anywhere in between replays records into
    an identical part file (offset-range naming) — duplicate overwrite,
    never loss.
  - Flush triggers: wall-clock hour boundary (the "hourly job"), a row cap
    (bounded memory under Databento-velocity replay), and clean shutdown.

Layout: data/parquet/{type}/venue={v}/date={YYYY-MM-DD}/hour={HH}/
            part-{partition}-{first_offset}.parquet   (zstd)

Run (host):  .venv/bin/python -m archiver.archiver
"""
from __future__ import annotations

import os
import signal
import sys
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from confluent_kafka import Consumer, TopicPartition
from prometheus_client import Counter, Gauge, start_http_server

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "proto"))
import marketdata_pb2 as md  # noqa: E402

from processor import wire  # noqa: E402

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:19092")
METRICS_PORT = int(os.environ.get("METRICS_PORT", "8004"))
OUT_ROOT = Path(os.environ.get("ARCHIVE_ROOT",
                Path(__file__).resolve().parent.parent / "data" / "parquet"))
MAX_ROWS = int(os.environ.get("ARCHIVE_MAX_ROWS", "250000"))  # per-buffer cap

ROWS_ARCHIVED = Counter("fathom_rows_archived_total",
                        "Rows written to parquet.", ["topic", "type"])
FILES_WRITTEN = Counter("fathom_parquet_files_total", "Part files written.")
BUFFERED = Gauge("fathom_archiver_buffered_rows", "Rows currently buffered.")

_LEVEL = pa.list_(pa.struct([("price", pa.float64()), ("quantity", pa.float64())]))
# NB: `venue` is deliberately NOT a file column — it's the hive partition key
# (venue=X/ in the path); duplicating it in-file breaks dataset reads with
# "incompatible types: string vs dictionary" on partition-aware readers.
_COMMON = [("symbol", pa.string()),
           ("event_ts_ns", pa.int64()), ("recv_ts_ns", pa.int64()),
           ("partition", pa.int32()), ("offset", pa.int64())]
SCHEMAS = {
    "trade": pa.schema([("trade_id", pa.int64()), ("price", pa.float64()),
                        ("quantity", pa.float64()), ("is_buyer_maker", pa.bool_()),
                        *_COMMON]),
    "snapshot": pa.schema([("last_update_id", pa.int64()),
                           ("bids", _LEVEL), ("asks", _LEVEL), *_COMMON]),
    "delta": pa.schema([("first_update_id", pa.int64()), ("last_update_id", pa.int64()),
                        ("bid_updates", _LEVEL), ("ask_updates", _LEVEL), *_COMMON]),
}


def _row(msg, partition: int, offset: int) -> tuple[str, dict] | None:
    """Proto -> (type-label, plain row dict). Non-archival types -> None."""
    common = {"venue": msg.venue, "symbol": msg.symbol,
              "event_ts_ns": msg.event_ts_ns, "recv_ts_ns": msg.recv_ts_ns,
              "partition": partition, "offset": offset}
    if isinstance(msg, md.Trade):
        return "trade", {"trade_id": msg.trade_id, "price": msg.price,
                         "quantity": msg.quantity,
                         "is_buyer_maker": msg.is_buyer_maker, **common}
    if isinstance(msg, md.OrderBookSnapshot):
        return "snapshot", {
            "last_update_id": msg.last_update_id,
            "bids": [{"price": lv.price, "quantity": lv.quantity} for lv in msg.bids],
            "asks": [{"price": lv.price, "quantity": lv.quantity} for lv in msg.asks],
            **common}
    if isinstance(msg, md.OrderBookDelta):
        return "delta", {
            "first_update_id": msg.first_update_id, "last_update_id": msg.last_update_id,
            "bid_updates": [{"price": lv.price, "quantity": lv.quantity}
                            for lv in msg.bid_updates],
            "ask_updates": [{"price": lv.price, "quantity": lv.quantity}
                            for lv in msg.ask_updates],
            **common}
    return None


class Archiver:
    def __init__(self) -> None:
        self._consumer = Consumer({
            "bootstrap.servers": BOOTSTRAP,
            "group.id": "fathom-archiver",
            "enable.auto.commit": False,          # MSG_052 c3 — commit-after-flush
            "auto.offset.reset": os.environ.get("OFFSET_RESET", "earliest"),
        })
        # buffers[(topic, type)] = (rows, {partition: max_offset})
        self._buffers: dict[tuple[str, str], tuple[list, dict[int, int]]] = \
            defaultdict(lambda: ([], {}))
        self._hour = self._now_hour()
        self._total_buffered = 0

    @staticmethod
    def _now_hour() -> str:
        return datetime.now(timezone.utc).strftime("%Y-%m-%d/%H")

    def run(self) -> None:
        self._consumer.subscribe(["^market\\.raw\\..*"])
        stop = {"flag": False}

        def _sig(*_a):
            stop["flag"] = True
        signal.signal(signal.SIGINT, _sig)
        signal.signal(signal.SIGTERM, _sig)
        print(f"archiver up: group=fathom-archiver root={OUT_ROOT} "
              f"max_rows={MAX_ROWS} metrics :{METRICS_PORT}", flush=True)

        while not stop["flag"]:
            kmsg = self._consumer.poll(1.0)
            if self._now_hour() != self._hour:
                self.flush()                       # the "hourly job"
                self._hour = self._now_hour()
            if kmsg is None:
                continue
            if kmsg.error():
                print(f"consume error: {kmsg.error()}", file=sys.stderr, flush=True)
                continue
            try:
                pb = wire.decode(kmsg.value())
            except wire.WireError as e:
                print(f"wire error {kmsg.topic()}@{kmsg.offset()}: {e}",
                      file=sys.stderr, flush=True)
                continue
            typed = _row(pb, kmsg.partition(), kmsg.offset())
            if typed is None:
                continue
            label, row = typed
            rows, offsets = self._buffers[(kmsg.topic(), label)]
            rows.append(row)
            offsets[kmsg.partition()] = max(offsets.get(kmsg.partition(), -1),
                                            kmsg.offset())
            self._total_buffered += 1
            BUFFERED.set(self._total_buffered)
            if self._total_buffered >= MAX_ROWS:
                self.flush()

        self.flush()
        self._consumer.close()
        print("archiver closed cleanly", flush=True)

    def flush(self) -> None:
        """Write every buffer tmp->fsync->rename, THEN commit max offsets."""
        if not self._total_buffered:
            return
        commit: dict[tuple[str, int], int] = {}
        date_part, hour_part = self._hour.split("/")
        for (topic, label), (rows, offsets) in list(self._buffers.items()):
            if not rows:
                continue
            venue = rows[0]["venue"]
            first = min(r["offset"] for r in rows)
            out_dir = (OUT_ROOT / label / f"venue={venue}"
                       / f"date={date_part}" / f"hour={hour_part}")
            out_dir.mkdir(parents=True, exist_ok=True)
            part = min(offsets)        # single-partition topics in practice
            final = out_dir / f"part-{part}-{first}.parquet"
            tmp = final.with_suffix(".parquet.tmp")
            table = pa.Table.from_pylist(rows, schema=SCHEMAS[label])
            pq.write_table(table, tmp, compression="zstd")
            with open(tmp, "rb") as fh:           # fsync before the rename
                os.fsync(fh.fileno())
            tmp.rename(final)                      # atomic on same filesystem
            ROWS_ARCHIVED.labels(topic, label).inc(len(rows))
            FILES_WRITTEN.inc()
            print(f"archived {len(rows):>7} {label:<8} -> {final}", flush=True)
            for p, off in offsets.items():
                key = (topic, p)
                commit[key] = max(commit.get(key, -1), off)
            self._buffers[(topic, label)] = ([], {})
        if commit:
            self._consumer.commit(offsets=[
                TopicPartition(t, p, off + 1) for (t, p), off in commit.items()
            ], asynchronous=False)
        self._total_buffered = 0
        BUFFERED.set(0)


if __name__ == "__main__":
    start_http_server(METRICS_PORT)
    Archiver().run()
