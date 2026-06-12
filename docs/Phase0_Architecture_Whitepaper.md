# Phase 0 Architecture Whitepaper: Fathom Project

## 1. Executive Summary
Phase 0 of the Fathom Project (Kafka Market Data Pipeline) established the physical scaffolding (Redpanda, TimescaleDB, ClickHouse) and finalized the core ingestion paradigms required for a high-frequency streaming order book reconstruction engine. Through rigorous agent-driven CI/CD auditing and empirical validation, Phase 0 locked critical decisions around storage schemas, serialization contracts, and network latency mechanics, purposefully steering clear of architectural bloat to optimize for deep LSM-Tree analytical workloads.

## 2. Core Architectural Decisions: Extracting the "Why"

### 2.1 The ELT Paradigm for OHLCV Aggregates
**Decision:** Shifting from upstream stream-processing (ETL) to an in-database continuous aggregation (ELT) model for OHLCV bar generation.
**The "Why":** The original master plan called for dedicated `ohlcv_1m` and `ohlcv_5m` tables managed by the ingestion application. During Day 4 execution, this was strategically abandoned in favor of TimescaleDB Continuous Aggregates (caggs) built directly over the raw `trades` hypertable. 
- **Producer Offloading:** Forcing the Python Kafka producer to maintain stateful, windowed OHLCV aggregations alongside L2 order book reconstruction creates severe CPU bottlenecks under market volatility, threatening the asyncio event loop and risking WebSocket disconnections. The new ELT model renders the producer a pure, stateless relay.
- **Data Integrity:** Deriving bars strictly in-database from immutable raw tick data guarantees mathematically perfect consistency and eliminates the risk of temporal desynchronization between granular trade streams and pre-computed Kafka bar topics.

### 2.2 Protobuf Schema: Nested `PriceLevel` vs. Flat Arrays
**Decision:** Enforcing a "Flat is Fast" schema constraint to minimize pointer indirection, with a singular, heavily debated exception for nested `PriceLevel` structs.
**The "Why":** The auditing process strictly mandated flat Protobuf schemas to reduce serialization latency and byte-bloat. To represent a hierarchical L2 order book level without nesting requires parallel arrays (e.g., `repeated double prices` and `repeated double qtys`).
- **The Python Desync Hazard:** Parallel arrays introduce a critical vector for index desynchronization. In a Python environment where `bisect` logic manages rapid array insertions, deletions, and sorts during high-volatility L2 delta applications, tracking indices across separate price and quantity arrays is error-prone.
- **The Compromise:** The `PriceLevel {price, qty}` nested message was approved as the sole exception to the flat rule. The atomicity of the price-quantity tuple ensures algorithmic safety, while the remainder of the pipeline adheres to flat representations.

### 2.3 The `is_late_arrival` Single-Path Ingestion Logic
**Decision:** Utilizing the "Wide & Filter" pattern—appending a boolean `is_late_arrival` column to the primary DB tables instead of bifurcating delayed events into a dedicated "quarantine" table.
**The "Why":** Dealing with out-of-order or gracefully delayed data (late arrivals) requires strict separation from the clean analytics dataset.
- **I/O Penalty and Batching Collapse:** Directing late data to a separate quarantine table physically splits the Python consumer's insert buffer. In column-oriented databases like ClickHouse, halving memory batch sizes to feed two destinations severely risks triggering `Too many parts` fatal crashes due to aggressive background merge operations.
- **Zero-Overhead Linear Append:** Appending everything linearly to a single table maximizes batch throughput. ClickHouse's columnar compression (LZ4/ZSTD) handles the `is_late_arrival` boolean column with virtually zero physical overhead. Downstream analytics safety is preserved by shipping `*_clean` views (e.g., `WHERE is_late_arrival = false`) bundled identically with the DDL, abstracting the raw LSM-Tree layout from the quants.

## 3. Operational Hardening & CI/CD Learnings
- **The Monotonic Latency Trap:** The system successfully isolated pure network transit time from application compute time. The `recv_ts_ns` timestamp is anchored via `time.monotonic_ns()` as the absolute first instruction within the asyncio WebSocket receive loop—prior to any JSON parsing or field access. 
- **Backpressure and The GIL:** Early implementations of Kafka queue full-states (`BufferError`) used synchronous `poll()` blocks. This froze the Python event loop, starving WebSocket ping-pong keepalives and triggering exchange disconnects. The final architecture leverages asynchronous yielding (`poll(0)` + `await asyncio.sleep(0.1)`), providing natural backpressure without risking socket drops.

## 4. Conclusion
Phase 0 successfully validated the core thesis of the Fathom Project: raw ingestion speed requires deterministic simplicity. By centralizing aggregations in the database, avoiding parallel array hazards, and utilizing single-path append logic to respect physical DB constraints, the architecture is primed to handle the massive microsecond-level tick intensity expected in Phase 1 and the ensuing Databento stress tests.

## 5. End-to-End Architecture Flowchart
```mermaid
flowchart TD
    %% Styling
    classDef venue fill:#2d3436,stroke:#74b9ff,stroke-width:2px,color:#fff;
    classDef python fill:#e1b12c,stroke:#333,stroke-width:2px,color:#000;
    classDef kafka fill:#e84393,stroke:#333,stroke-width:2px,color:#fff;
    classDef db fill:#0984e3,stroke:#333,stroke-width:2px,color:#fff;
    classDef metrics fill:#d63031,stroke:#333,stroke-width:2px,color:#fff;
    
    subgraph Venues ["1. Data Sources (Venues)"]
        B[Binance WebSocket<br/>@depth20, @trade]:::venue
        C[Coinbase WebSocket<br/>l2update, match]:::venue
        D[Databento<br/>Institutional MBO/MBP]:::venue
    end

    subgraph Producer ["2. Asyncio Ingestion Engine (producer.py)"]
        direction TB
        subgraph Capture ["Latency Trap"]
            T1(recv_ts_ns = time.monotonic_ns())
        end
        
        subgraph Core ["Venue-Agnostic Core"]
            Parser(Venue Abstraction Parser<br/>JSON -> Python Dataclass)
            Norm(Normalization<br/>Timestamp Anchor MS/ISO -> NS)
        end

        subgraph Serialize ["Protobuf Serialization"]
            P_Trade[[marketdata.Trade]]
            P_Snap[[marketdata.OrderBookSnapshot]]
            P_Delta[[marketdata.OrderBookDelta]]
        end
        
        subgraph Backpressure ["Async Delivery & Backpressure"]
            BP(BufferError Trap<br/>poll(0) -> await sleep)
            Metrics((Prometheus Metrics<br/>delivery_callback ACK)):::metrics
        end
        
        Capture --> Core
        Core --> Serialize
        Serialize --> Backpressure
        Backpressure -.-> Metrics
    end

    subgraph MessageBroker ["3. Redpanda / Kafka Cluster"]
        direction TB
        Topic[(Topic:<br/>market.raw.{venue}.{symbol})]:::kafka
        SR{{Schema Registry<br/>RecordNameStrategy}}:::kafka
        
        Topic -. Schema Validation .-> SR
    end

    subgraph Storage ["4. Storage & ELT (Consumer + Databases)"]
        subgraph TSDB ["TimescaleDB"]
            TS_Raw[(trades / features)]:::db
            TS_Agg[(Continuous Aggregates<br/>1m/5m OHLCV)]:::db
            TS_Clean[ *_clean Views<br/>WHERE is_late_arrival=false]
            TS_Raw --> TS_Agg
            TS_Raw -.-> TS_Clean
        end
        
        subgraph CH ["ClickHouse"]
            CH_Raw[(trades<br/>ReplacingMergeTree)]:::db
            CH_MV[(Materialized Views<br/>latency_us extraction)]:::db
            CH_Clean[ *_clean Views]
            CH_Raw --> CH_MV
            CH_Raw -.-> CH_Clean
        end
    end

    %% Flow Connections
    Venues == "Raw JSON Stream" ==> Capture
    Backpressure == "Idempotent + LZ4 Publish" ==> Topic
    Topic == "Consumer Batch Pull" ==> Storage

    %% Classes
    class T1,Parser,Norm,P_Trade,P_Snap,P_Delta,BP python
```
