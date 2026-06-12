"""Fathom Phase 1 — live streaming ingestion producer (venue-agnostic).

Binance + Coinbase WebSockets -> protobuf -> Redpanda topics
`market.raw.{venue}.{symbol}`. One asyncio task per venue, sharing a single
Kafka producer + per-proto-type serializers. The only venue-specific code lives
in producer/venues.py; this core never parses an exchange payload itself.

Design (ratified MSG_030 + decisions A/B/C, backpressure fix MSG_035):
  - asyncio + confluent-kafka (librdkafka) ONLY. No streaming frameworks.
  - LATENCY TRAP: recv_ts_ns = time.monotonic_ns() is the FIRST statement in
    each receive-loop body, before json.loads / parse.
  - RecordNameStrategy: Trade / OrderBookSnapshot / OrderBookDelta each register
    their own SR subject — multiple types per topic, frozen schema untouched.
  - Idempotent producer (acks=all, ordered) + lz4.
  - Non-blocking async backpressure: on BufferError, poll(0) then
    `await asyncio.sleep` — never freezes the loop (would starve WS keepalives).
  - Exponential backoff + jitter per venue; messages_produced_total{venue,
    symbol,type} incremented on confirmed delivery.

Raw relay only — order-book reconstruction is Phase 2.

Run (host):  .venv/bin/python -m producer.producer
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

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "proto"))
import marketdata_pb2 as md  # noqa: E402

from producer import venues  # noqa: E402
from producer.venues import Venue  # noqa: E402

# --- Config (env-overridable; defaults target the docker-compose network) ----
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:19092")
SR_URL = os.environ.get("SCHEMA_REGISTRY_URL", "http://localhost:18081")
METRICS_PORT = int(os.environ.get("METRICS_PORT", "8002"))

BACKOFF_BASE_S = 1.0
BACKOFF_CAP_S = 30.0
BACKOFF_JITTER_S = 0.5
HEALTHY_AFTER_S = 60.0   # a connection surviving this long resets the backoff ramp

MESSAGES_PRODUCED = Counter(
    "messages_produced_total",
    "Messages confirmed delivered to Redpanda.",
    ["venue", "symbol", "type"],
)


def _on_delivery(venue: str, symbol: str, msg_type: str, err, _msg) -> None:
    """librdkafka delivery callback. Counts only ACKed messages (err is None).
    Runs on the producer poll thread — keep it cheap."""
    if err is not None:
        print(f"DELIVERY FAILED [{venue}/{msg_type}]: {err}", file=sys.stderr, flush=True)
        return
    MESSAGES_PRODUCED.labels(venue, symbol, msg_type).inc()


class FathomProducer:
    """Shared Kafka producer + per-proto-type serializers. Under
    RecordNameStrategy each serializer auto-registers its own subject
    (marketdata.Trade / .OrderBookSnapshot / .OrderBookDelta) regardless of
    which venue/topic emitted it."""

    def __init__(self) -> None:
        self._producer = Producer({
            "bootstrap.servers": BOOTSTRAP,
            "client.id": "fathom-producer",
            "enable.idempotence": True,   # => acks=all, retries, ordered, in-flight<=5
            "compression.type": "lz4",    # AUDITOR mandate (MSG_022)
            "linger.ms": 5,
        })
        sr = SchemaRegistryClient({"url": SR_URL})
        conf = {"subject.name.strategy": record_subject_name_strategy}
        self._ser = {
            md.Trade: ProtobufSerializer(md.Trade, sr, conf),
            md.OrderBookSnapshot: ProtobufSerializer(md.OrderBookSnapshot, sr, conf),
            md.OrderBookDelta: ProtobufSerializer(md.OrderBookDelta, sr, conf),
        }

    async def handle(self, venue: Venue, raw: str, recv_ts_ns: int) -> None:
        """Parse one raw WS frame via the venue adapter and enqueue it. Unknown
        / control frames (parse -> None) are dropped."""
        parsed = venue.parse(json.loads(raw), recv_ts_ns)
        if parsed is None:
            return
        pb, msg_type = parsed
        await self.publish(venue, pb, msg_type)

    async def publish(self, venue: Venue, pb, msg_type: str) -> None:
        """Serialize an already-built proto and enqueue it. The seam between
        parsing and transport: WS venues arrive via `handle`, non-WS sources
        (Databento DBN replay) build protos themselves and publish here —
        one serializer set, one backpressure path, regardless of source."""
        ctx = SerializationContext(venue.topic, MessageField.VALUE)
        value = self._ser[type(pb)](pb, ctx)
        await self._enqueue(venue, value, msg_type)

    async def _enqueue(self, venue: Venue, value: bytes, msg_type: str) -> None:
        """Enqueue with non-blocking backpressure (QA MSG_035): on a full local
        queue, serve callbacks with poll(0) then `await asyncio.sleep` to yield
        — the loop keeps WS keepalives + the poll task draining — and retry.
        Never blocks the event loop, never drops data."""
        cb = partial(_on_delivery, venue.name, venue.symbol, msg_type)
        key = venue.symbol.encode()
        stalls = 0
        while True:
            try:
                self._producer.produce(venue.topic, key=key, value=value, on_delivery=cb)
                return
            except BufferError:
                self._producer.poll(0)
                stalls += 1
                if stalls % 50 == 0:
                    print(f"backpressure: {venue.name} queue full {stalls * 0.1:.0f}s "
                          f"[{msg_type}]", file=sys.stderr, flush=True)
                await asyncio.sleep(0.1)

    def poll(self) -> None:
        self._producer.poll(0)

    def flush(self) -> None:
        self._producer.flush(10)


async def _poll_loop(producer: FathomProducer, stop: asyncio.Event) -> None:
    """Serve librdkafka delivery callbacks off the event loop."""
    while not stop.is_set():
        producer.poll()
        await asyncio.sleep(0.05)


async def _stream(producer: FathomProducer, venue: Venue, stop: asyncio.Event) -> None:
    """Connect one venue, relay frames, reconnect with exponential backoff +
    jitter until stopped. recv_ts_ns is stamped before any parsing."""
    connect_kw: dict = {"max_queue": 4096}
    if venue.max_size is not None:
        connect_kw["max_size"] = venue.max_size  # Coinbase snapshot is >1 MiB

    attempt = 0
    while not stop.is_set():
        try:
            connected_at = time.monotonic()
            async with websockets.connect(venue.ws_url, **connect_kw) as ws:
                if venue.subscribe is not None:
                    await ws.send(json.dumps(venue.subscribe))
                print(f"WS connected {venue.name} -> {venue.topic}", flush=True)
                if venue.bootstrap is not None:
                    # Snapshot-first sync (MSG_052/053): blocking HTTP fetch
                    # off-loop, published before any stream frame.
                    parsed = await asyncio.to_thread(venue.bootstrap, time.monotonic_ns())
                    if parsed is not None:
                        pb, msg_type = parsed
                        await producer.publish(venue, pb, msg_type)
                        print(f"bootstrap snapshot published {venue.name}", flush=True)
                async for raw in ws:
                    recv_ts_ns = time.monotonic_ns()  # LATENCY TRAP — first line
                    if attempt and time.monotonic() - connected_at >= HEALTHY_AFTER_S:
                        attempt = 0
                    await producer.handle(venue, raw, recv_ts_ns)
                    if stop.is_set():
                        break
            if venue.one_shot:
                # Replay venues: server closing the WS = window exhausted. Done.
                print(f"replay complete {venue.name}", flush=True)
                return
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001 — any drop -> backoff + reconnect
            if stop.is_set():
                break
            attempt += 1
            delay = min(BACKOFF_BASE_S * 2 ** (attempt - 1), BACKOFF_CAP_S)
            delay += random.uniform(0, BACKOFF_JITTER_S)
            print(f"WS dropped {venue.name} ({e!r}); reconnect attempt {attempt} "
                  f"in {delay:.1f}s", file=sys.stderr, flush=True)
            try:
                await asyncio.wait_for(stop.wait(), timeout=delay)
            except asyncio.TimeoutError:
                pass


def _select_venues() -> tuple:
    """Live venues by default; `--replay tardis` (or REPLAY=tardis) swaps in
    the historical Binance replay venue — same parser, same core, M3 parity.
    Window via --from/--to (REPLAY_FROM/REPLAY_TO), default first-of-month
    (free tier on tardis-machine)."""
    import argparse
    p = argparse.ArgumentParser()
    p.add_argument("--replay", choices=["tardis"], default=os.environ.get("REPLAY"))
    p.add_argument("--from", dest="replay_from",
                   default=os.environ.get("REPLAY_FROM", "2026-06-01"))
    p.add_argument("--to", dest="replay_to",
                   default=os.environ.get("REPLAY_TO", "2026-06-01 00:05"))
    args = p.parse_args()
    if args.replay == "tardis":
        return (venues.tardis_binance_replay(
            args.replay_from, args.replay_to,
            tardis_http=os.environ.get("TARDIS_HTTP", "http://localhost:8000"),
            tardis_ws=os.environ.get("TARDIS_WS", "ws://localhost:8001"),
        ),)
    return venues.ALL


async def main(active: tuple) -> None:
    start_http_server(METRICS_PORT)
    names = ", ".join(v.name for v in active)
    print(f"metrics on :{METRICS_PORT}  bootstrap={BOOTSTRAP}  venues=[{names}]", flush=True)
    producer = FathomProducer()
    stop = asyncio.Event()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)

    poller = asyncio.create_task(_poll_loop(producer, stop))
    streams = [asyncio.create_task(_stream(producer, v, stop)) for v in active]
    try:
        await asyncio.gather(*streams)
    finally:
        stop.set()
        poller.cancel()
        producer.flush()
        print("flushed, exiting", flush=True)


if __name__ == "__main__":
    asyncio.run(main(_select_venues()))
