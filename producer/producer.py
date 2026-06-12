"""Fathom Phase 1 — live streaming ingestion producer.

Binance WebSocket -> protobuf -> Redpanda topic `market.raw.binance.btcusdt`.

Design (ratified MSG_030 constraints + MSG_032/033 decisions A/B/C):
  - asyncio + confluent-kafka-python (librdkafka) ONLY. No streaming frameworks.
  - LATENCY TRAP: `recv_ts_ns = time.monotonic_ns()` is the FIRST statement in
    the receive-loop body, before json.loads, before any field touch. Every µs
    lost before that stamp corrupts the tick-to-store latency metric.
  - One topic, two proto types (Trade + OrderBookSnapshot) multiplexed via
    RecordNameStrategy — each registers its own SR subject (marketdata.Trade /
    marketdata.OrderBookSnapshot) WITHOUT a oneof envelope, keeping the
    M4-frozen schema intact (decision A).
  - Idempotent producer (acks=all, ordered) + lz4 compression — correctness
    first for the lossless-replay claim (decision B).
  - depth20 carries no exchange timestamp -> event_ts_ns = 0 sentinel; trade
    `T` is ms -> ns via normalize.binance_ms_to_ns (decision C).
  - Exponential backoff + jitter on WS reconnect; messages_produced_total
    Prometheus counter, incremented on confirmed delivery.

This is a RAW RELAY. Order-book reconstruction (snapshot+delta sync, gap
detection) is Phase 2's processor — the producer never interprets the book.

Run (host):  .venv/bin/python -m producer.producer
Run (container): see docker-compose `producer` service.
"""

from __future__ import annotations

import asyncio
import json
import os
import random
import signal
import sys
import time
from functools import partial
from pathlib import Path

import websockets
from confluent_kafka import Producer
from confluent_kafka.schema_registry import (
    SchemaRegistryClient,
    record_subject_name_strategy,
)
from confluent_kafka.schema_registry.protobuf import ProtobufSerializer
from confluent_kafka.serialization import MessageField, SerializationContext
from prometheus_client import Counter, start_http_server

# Generated bindings live in proto/ (gitignored — run scripts/gen_proto.sh).
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "proto"))
import marketdata_pb2 as md  # noqa: E402

from producer.normalize import binance_ms_to_ns  # noqa: E402

# --- Config (env-overridable; defaults target the docker-compose network) ----
VENUE = "binance"
SYMBOL = "btcusdt"
TOPIC = os.environ.get("PRODUCER_TOPIC", f"market.raw.{VENUE}.{SYMBOL}")
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:19092")
SR_URL = os.environ.get("SCHEMA_REGISTRY_URL", "http://localhost:18081")
METRICS_PORT = int(os.environ.get("METRICS_PORT", "8002"))
WS_URL = os.environ.get(
    "BINANCE_WS_URL",
    "wss://stream.binance.com:9443/stream?"
    "streams=btcusdt@depth20@100ms/btcusdt@trade",
)

# Backoff schedule for WS reconnect.
BACKOFF_BASE_S = 1.0
BACKOFF_CAP_S = 30.0
BACKOFF_JITTER_S = 0.5
# A connection that survives this long is "healthy" -> reset the backoff ramp.
HEALTHY_AFTER_S = 60.0

MESSAGES_PRODUCED = Counter(
    "messages_produced_total",
    "Messages confirmed delivered to Redpanda.",
    ["venue", "symbol", "type"],
)


def _on_delivery(venue: str, symbol: str, msg_type: str, err, _msg) -> None:
    """librdkafka delivery callback. Counts only ACKed messages (err is None)
    so the metric reflects what actually reached the broker, not what we tried
    to enqueue. Runs on the producer's poll thread — keep it cheap."""
    if err is not None:
        print(f"DELIVERY FAILED [{msg_type}]: {err}", file=sys.stderr, flush=True)
        return
    MESSAGES_PRODUCED.labels(venue, symbol, msg_type).inc()


def _to_trade(data: dict, recv_ts_ns: int) -> md.Trade:
    """Binance @trade payload -> Trade proto. `T` (trade time, ms) -> ns."""
    return md.Trade(
        venue=VENUE,
        symbol=SYMBOL,
        trade_id=int(data["t"]),
        price=float(data["p"]),
        quantity=float(data["q"]),
        is_buyer_maker=bool(data["m"]),
        event_ts_ns=binance_ms_to_ns(data["T"]),
        recv_ts_ns=recv_ts_ns,
    )


def _to_snapshot(data: dict, recv_ts_ns: int) -> md.OrderBookSnapshot:
    """Binance @depth20 partial-book payload -> OrderBookSnapshot proto.
    depth20 carries lastUpdateId only — NO exchange timestamp -> event_ts_ns=0."""
    return md.OrderBookSnapshot(
        venue=VENUE,
        symbol=SYMBOL,
        last_update_id=int(data["lastUpdateId"]),
        bids=[md.PriceLevel(price=float(p), quantity=float(q)) for p, q in data["bids"]],
        asks=[md.PriceLevel(price=float(p), quantity=float(q)) for p, q in data["asks"]],
        event_ts_ns=0,
        recv_ts_ns=recv_ts_ns,
    )


class FathomProducer:
    """Owns the Kafka producer + per-type protobuf serializers and the
    JSON->proto dispatch. Serializers are bound one-per-message-type; under
    RecordNameStrategy each auto-registers its own subject on first produce."""

    def __init__(self) -> None:
        self._producer = Producer({
            "bootstrap.servers": BOOTSTRAP,
            "client.id": "fathom-producer",
            "enable.idempotence": True,   # => acks=all, retries, ordered, in-flight<=5
            "compression.type": "lz4",    # AUDITOR mandate (MSG_022)
            "linger.ms": 5,               # tiny batch window; near-zero added latency
        })
        sr = SchemaRegistryClient({"url": SR_URL})
        ser_conf = {"subject.name.strategy": record_subject_name_strategy}
        self._trade_ser = ProtobufSerializer(md.Trade, sr, ser_conf)
        self._snapshot_ser = ProtobufSerializer(md.OrderBookSnapshot, sr, ser_conf)
        self._ctx = SerializationContext(TOPIC, MessageField.VALUE)

    async def handle(self, raw: str, recv_ts_ns: int) -> None:
        """Map one raw WS frame to a proto and enqueue it. Unknown streams are
        dropped silently — we only relay the two Phase-1 streams. Async because
        _enqueue may yield to the loop under backpressure (see below)."""
        msg = json.loads(raw)
        stream = msg.get("stream", "")
        data = msg.get("data")
        if data is None:
            return

        if "@depth20" in stream:
            pb = _to_snapshot(data, recv_ts_ns)
            value = self._snapshot_ser(pb, self._ctx)
            msg_type = "snapshot"
        elif stream.endswith("@trade"):
            pb = _to_trade(data, recv_ts_ns)
            value = self._trade_ser(pb, self._ctx)
            msg_type = "trade"
        else:
            return

        # Keyed by symbol so all messages for a symbol share one partition and
        # stay ordered (idempotence guarantees no dup/reorder within it).
        await self._enqueue(value, msg_type)

    async def _enqueue(self, value: bytes, msg_type: str) -> None:
        """Enqueue with non-blocking backpressure (QA MSG_035).

        librdkafka's local queue can fill faster than it drains under bursts.
        On BufferError we must NEVER block the event loop (a synchronous
        poll(0.5) would freeze it for 500ms and starve the WebSocket's
        ping/pong, getting us disconnected). Instead: serve callbacks with a
        non-blocking poll(0), then `await asyncio.sleep` to yield — the loop
        keeps WS keepalives + the background poll task running, draining the
        queue — and retry. Loops until the produce is accepted, applying
        natural backpressure to WS consumption rather than dropping data."""
        cb = partial(_on_delivery, VENUE, SYMBOL, msg_type)
        stalls = 0
        while True:
            try:
                self._producer.produce(TOPIC, key=SYMBOL.encode(), value=value,
                                       on_delivery=cb)
                return
            except BufferError:
                self._producer.poll(0)            # non-blocking: serve callbacks
                stalls += 1
                if stalls % 50 == 0:              # ~5s of sustained backpressure
                    print(f"backpressure: local queue full {stalls*0.1:.0f}s "
                          f"[{msg_type}]", file=sys.stderr, flush=True)
                await asyncio.sleep(0.1)          # yield — loop stays responsive

    def poll(self) -> None:
        self._producer.poll(0)

    def flush(self) -> None:
        self._producer.flush(10)


async def _poll_loop(producer: FathomProducer, stop: asyncio.Event) -> None:
    """Continuously serve librdkafka delivery callbacks off the event loop."""
    while not stop.is_set():
        producer.poll()
        await asyncio.sleep(0.05)


async def _stream(producer: FathomProducer, stop: asyncio.Event) -> None:
    """Connect, relay frames, reconnect with exponential backoff + jitter until
    stopped. recv_ts_ns is stamped before any parsing (the latency trap)."""
    attempt = 0
    while not stop.is_set():
        try:
            connected_at = time.monotonic()
            async with websockets.connect(WS_URL, max_queue=4096) as ws:
                print(f"WS connected -> {TOPIC}", flush=True)
                async for raw in ws:
                    recv_ts_ns = time.monotonic_ns()  # LATENCY TRAP — first line
                    if attempt and time.monotonic() - connected_at >= HEALTHY_AFTER_S:
                        attempt = 0  # connection proven healthy; reset backoff ramp
                    await producer.handle(raw, recv_ts_ns)
                    if stop.is_set():
                        break
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001 — any drop -> backoff + reconnect
            if stop.is_set():
                break
            attempt += 1
            delay = min(BACKOFF_BASE_S * 2 ** (attempt - 1), BACKOFF_CAP_S)
            delay += random.uniform(0, BACKOFF_JITTER_S)
            print(f"WS dropped ({e!r}); reconnect attempt {attempt} in {delay:.1f}s",
                  file=sys.stderr, flush=True)
            try:
                await asyncio.wait_for(stop.wait(), timeout=delay)
            except asyncio.TimeoutError:
                pass


async def main() -> None:
    start_http_server(METRICS_PORT)
    print(f"metrics on :{METRICS_PORT}  bootstrap={BOOTSTRAP}  sr={SR_URL}", flush=True)
    producer = FathomProducer()
    stop = asyncio.Event()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)

    poller = asyncio.create_task(_poll_loop(producer, stop))
    try:
        await _stream(producer, stop)
    finally:
        stop.set()
        poller.cancel()
        producer.flush()
        print("flushed, exiting", flush=True)


if __name__ == "__main__":
    asyncio.run(main())
