"""Fathom Phase 2 — the reconstruction engine (consumer/processor).

market.raw.* (Binance + Coinbase) -> wire-routed protobuf -> per-venue order
book reconstruction -> microstructure features -> (a) market.derived.{venue}.
{symbol} topic, (b) batched dual-store sink (TimescaleDB + ClickHouse).

Constraints (MSG_040, amended by MSG_041/042):
  - confluent-kafka consumer, RecordNameStrategy routing via processor/wire.py
    (manual Confluent-header parse — the only native way to route multiplexed
    proto types without an envelope).
  - Per-venue/per-symbol in-memory books; snapshot = clear+rewrite; delta
    mutates; qty==0 deletes; gap -> critical log + state drop until snapshot.
  - FULL feature set (mid, microprice, OBI top1/top5, effective spread) per
    successful mutation — scope shrink rejected in MSG_041, conceded MSG_042.
  - Flush 1,000 rows OR 1.0s; psycopg3 executemany under pipeline; concurrent
    store writes; store_ts_ns stamped immediately pre-flush; histogram
    fathom_tick_to_store_latency_ns on :8003.
  - Offsets committed only AFTER a successful flush (at-least-once; CH
    ReplacingMergeTree dedups replays, TS may duplicate on crash-rebalance —
    accepted Phase 2 bound).

Run (host):  .venv/bin/python -m processor.consumer
"""
from __future__ import annotations

import os
import signal
import sys
import time
from pathlib import Path

from confluent_kafka import Consumer, Producer
from confluent_kafka.schema_registry import (
    SchemaRegistryClient,
    record_subject_name_strategy,
)
from confluent_kafka.schema_registry.protobuf import ProtobufSerializer
from confluent_kafka.serialization import MessageField, SerializationContext
from prometheus_client import Counter, Gauge, start_http_server

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "proto"))
import marketdata_pb2 as md  # noqa: E402

from processor import wire  # noqa: E402
from processor.features import compute  # noqa: E402
from processor.orderbook import OrderBook  # noqa: E402
from processor.sinks import DualSink  # noqa: E402

# --- Config -------------------------------------------------------------------
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:19092")
SR_URL = os.environ.get("SCHEMA_REGISTRY_URL", "http://localhost:18081")
METRICS_PORT = int(os.environ.get("METRICS_PORT", "8003"))
RAW_TOPICS = os.environ.get(
    "RAW_TOPICS", "market.raw.binance.btcusdt,market.raw.coinbase.btcusd").split(",")
OFFSET_RESET = os.environ.get("OFFSET_RESET", "latest")

# Chunk-B latency knobs (MSG_043 conflict on record -> tuning sanctioned).
# Defaults = librdkafka defaults, so an unset env changes nothing.
FETCH_WAIT_MAX_MS = int(os.environ.get("FETCH_WAIT_MAX_MS", "500"))
FETCH_MIN_BYTES = int(os.environ.get("FETCH_MIN_BYTES", "1"))
QUEUED_MIN_MESSAGES = int(os.environ.get("QUEUED_MIN_MESSAGES", "100000"))
# COMMIT_ASYNC=1: offsets still committed strictly AFTER a successful flush
# (the at-least-once contract is the ORDERING, unchanged) — but the commit
# round-trip no longer blocks the consume loop. A failed async commit just
# re-delivers an already-flushed batch.
COMMIT_ASYNC = os.environ.get("COMMIT_ASYNC", "0") == "1"
# PIPELINED_FLUSH=1: sink writes happen in a background thread while the
# loop keeps consuming; offsets captured at buffer-swap are committed when
# that batch's write completes. Same at-least-once ordering, no hot-path
# stall (the sync flush every FLUSH_SECONDS starves consumption — measured).
PIPELINED_FLUSH = os.environ.get("PIPELINED_FLUSH", "0") == "1"
# poll() blocks up to this long when no message is waiting — during quiet
# gaps that delay is added straight onto buffered rows' age, so it must be
# smaller than the flush window or it IS the tail latency.
POLL_TIMEOUT_S = float(os.environ.get("POLL_TIMEOUT_S", "0.1"))

PG_DSN = (f"host={os.environ.get('PGHOST', 'localhost')} "
          f"port={os.environ.get('PGPORT', '5432')} "
          f"dbname={os.environ.get('POSTGRES_DB', 'fathom')} "
          f"user={os.environ.get('POSTGRES_USER', 'fathom')} "
          f"password={os.environ.get('POSTGRES_PASSWORD', '')}")
CH_HOST = os.environ.get("CH_HOST", "localhost")
CH_PORT = int(os.environ.get("CH_PORT", "8123"))
CH_USER = os.environ.get("CLICKHOUSE_USER", "fathom")
CH_PASSWORD = os.environ.get("CLICKHOUSE_PASSWORD", "")
CH_DB = os.environ.get("CLICKHOUSE_DB", "fathom")

TRADE_RECENCY_NS = 5_000_000_000   # eff-spread joins trades <5s old (monotonic)

MESSAGES_CONSUMED = Counter(
    "fathom_messages_consumed_total", "Raw messages consumed.", ["venue", "type"])
DERIVED_PUBLISHED = Counter(
    "fathom_derived_published_total", "DerivedFeatures published.", ["venue"])
BOOK_GAPS = Gauge(
    "fathom_book_gaps_total", "Lifetime gap detections per book.", ["venue", "symbol"])


class Processor:
    def __init__(self) -> None:
        self._consumer = Consumer({
            "bootstrap.servers": BOOTSTRAP,
            "group.id": os.environ.get("CONSUMER_GROUP", "fathom-processor"),  # replay runs use a side group
            "auto.offset.reset": OFFSET_RESET,
            "enable.auto.commit": False,       # commit AFTER successful flush only
            "fetch.wait.max.ms": FETCH_WAIT_MAX_MS,
            "fetch.min.bytes": FETCH_MIN_BYTES,
            "queued.min.messages": QUEUED_MIN_MESSAGES,
        })
        self._producer = Producer({
            "bootstrap.servers": BOOTSTRAP,
            "client.id": "fathom-processor",
            "enable.idempotence": True,
            "compression.type": "lz4",
            "linger.ms": 5,
        })
        sr = SchemaRegistryClient({"url": SR_URL})
        self._derived_ser = ProtobufSerializer(
            md.DerivedFeatures, sr, {"subject.name.strategy": record_subject_name_strategy})
        self._sink = DualSink(PG_DSN, CH_HOST, CH_PORT, CH_USER, CH_PASSWORD, CH_DB)
        self._books: dict[tuple[str, str], OrderBook] = {}
        self._last_trade: dict[tuple[str, str], tuple[float, int]] = {}  # (price, mono_ns)
        self._max_event_ts: dict[tuple[str, str], int] = {}              # late detection

    def _book(self, venue: str, symbol: str) -> OrderBook:
        key = (venue, symbol)
        if key not in self._books:
            self._books[key] = OrderBook(venue, symbol)
        return self._books[key]

    # -- message handlers --------------------------------------------------------
    def _on_trade(self, t) -> None:
        key = (t.venue, t.symbol)
        late = t.event_ts_ns < self._max_event_ts.get(key, 0)
        if not late:
            self._max_event_ts[key] = t.event_ts_ns
        self._last_trade[key] = (t.price, time.monotonic_ns())
        self._sink.add_trade(t, late)
        MESSAGES_CONSUMED.labels(t.venue, "trade").inc()

    def _on_book_msg(self, msg, is_snapshot: bool) -> None:
        book = self._book(msg.venue, msg.symbol)
        mutated = (book.apply_snapshot(msg) if is_snapshot else book.apply_delta(msg))
        BOOK_GAPS.labels(msg.venue, msg.symbol).set(book.gap_count)
        MESSAGES_CONSUMED.labels(msg.venue, "snapshot" if is_snapshot else "delta").inc()
        if not mutated:
            return
        self._emit_features(book, msg.recv_ts_ns)

    def _emit_features(self, book: OrderBook, recv_ts_ns: int) -> None:
        key = (book.venue, book.symbol)
        last = self._last_trade.get(key)
        trade_price = (last[0] if last and
                       time.monotonic_ns() - last[1] <= TRADE_RECENCY_NS else None)
        fs = compute(book, trade_price)
        if fs is None:
            return                                   # one-sided book — skip

        wall_ns = time.time_ns()                      # DB derived_at (wall clock)
        self._sink.add_features(book.venue, book.symbol, wall_ns, fs, recv_ts_ns)

        topic = f"market.derived.{book.venue}.{book.symbol}"
        pb = md.DerivedFeatures(
            venue=book.venue, symbol=book.symbol,
            derived_at_ns=time.monotonic_ns(),        # proto: monotonic per schema
            mid_price=fs.mid_price, microprice=fs.microprice,
            obi_top1=fs.obi_top1, obi_top5=fs.obi_top5,
            effective_spread=fs.effective_spread or 0.0,  # proto3: 0.0 sentinel
            best_bid=fs.best_bid, best_ask=fs.best_ask,
            best_bid_qty=fs.best_bid_qty, best_ask_qty=fs.best_ask_qty,
            recv_ts_ns=recv_ts_ns,
        )
        value = self._derived_ser(pb, SerializationContext(topic, MessageField.VALUE))
        self._producer.produce(topic, key=book.symbol.encode(), value=value)
        DERIVED_PUBLISHED.labels(book.venue).inc()

    # -- main loop -----------------------------------------------------------------
    def run(self, stop_flag: dict) -> None:
        self._pending = None
        self._pending_offsets = []
        self._consumer.subscribe(RAW_TOPICS)
        print(f"consuming {RAW_TOPICS}  metrics :{METRICS_PORT}", flush=True)
        try:
            while not stop_flag["stop"]:
                msg = self._consumer.poll(POLL_TIMEOUT_S)
                self._producer.poll(0)
                if msg is not None:
                    if msg.error():
                        print(f"consumer error: {msg.error()}", file=sys.stderr, flush=True)
                        continue
                    try:
                        pb = wire.decode(msg.value())
                    except wire.WireError as e:
                        print(f"wire error (skipped): {e}", file=sys.stderr, flush=True)
                        continue
                    if isinstance(pb, md.Trade):
                        self._on_trade(pb)
                    elif isinstance(pb, md.OrderBookSnapshot):
                        self._on_book_msg(pb, is_snapshot=True)
                    elif isinstance(pb, md.OrderBookDelta):
                        self._on_book_msg(pb, is_snapshot=False)
                    # other types (OHLCVBar etc.) — not consumed in Phase 2

                if PIPELINED_FLUSH:
                    if self._pending is not None and self._pending.done():
                        self._pending.result()      # store failure -> crash, no commit
                        if self._pending_offsets:
                            self._consumer.commit(offsets=self._pending_offsets,
                                                  asynchronous=COMMIT_ASYNC)
                        self._pending = None
                    if self._pending is None and self._sink.should_flush():
                        offsets = [tp for tp in
                                   self._consumer.position(self._consumer.assignment())
                                   if tp.offset > 0]
                        fut = self._sink.flush_async()
                        if fut is not None:
                            self._pending, self._pending_offsets = fut, offsets
                elif self._sink.should_flush():
                    if self._sink.flush():
                        self._consumer.commit(asynchronous=COMMIT_ASYNC)  # post-flush only
        finally:
            try:
                if self._pending is not None:
                    self._pending.result()
                    if self._pending_offsets:
                        self._consumer.commit(offsets=self._pending_offsets,
                                              asynchronous=False)
            except Exception as e:  # noqa: BLE001 — uncommitted = redelivered, safe
                print(f"in-flight flush failed at shutdown: {e}", file=sys.stderr, flush=True)
            self._sink.close()
            self._producer.flush(10)
            self._consumer.close()
            print("processor closed cleanly", flush=True)


def main() -> None:
    start_http_server(METRICS_PORT)
    stop_flag = {"stop": False}
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop_flag.__setitem__("stop", True))
    Processor().run(stop_flag)


if __name__ == "__main__":
    main()
