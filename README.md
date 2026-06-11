# Fathom

Streaming order book reconstruction engine. Ingests live L2 market data via WebSocket, publishes to Redpanda (Kafka-compatible) with Protobuf encoding, reconstructs incremental order books in a Python consumer, computes microprice/OBI/effective-spread as a derived topic, and stores results in TimescaleDB (hot) + ClickHouse (analytics) + Parquet (archive).

End-to-end P99 tick-to-store target: **<50ms** on local Docker.

> Tagline: TBD

## Status

Planning complete, build starting. Full master plan (stack decisions, schemas, data sources, milestones) lives in the vault: `Projects/Fathom — Kafka Market Data Pipeline.md`.

Sprint-level breakdown for the current phase: [`docs/phase-0-sprint-plan.md`](docs/phase-0-sprint-plan.md).

## Stack

- **Broker:** Redpanda (Docker, `--smp=1 --memory=1G`)
- **Schema:** Protobuf + Redpanda Schema Registry
- **Producer:** Python asyncio + confluent-kafka-python
- **Processing:** Plain Python consumer (order book reconstruction + derived features)
- **Hot store:** TimescaleDB (hypertables)
- **Analytics:** ClickHouse
- **Archive:** Parquet
- **Monitoring:** Prometheus + Grafana

## Data Sources

- Binance WebSocket (live L2 depth + trades)
- Tardis-machine (historical replay, deterministic)
- Databento (ES futures MBP-10, capstone)

## What this is not

No trading strategy, no Kubernetes, no cloud deployment, no ML price prediction, no Spark/Delta Lake. Infra signal, not research signal. See master plan for full scope guardrails.
