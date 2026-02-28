# Binance → Kafka Real-Time Producer

A pure Kotlin application that streams real-time cryptocurrency trade and kline
(candlestick) data from the Binance WebSocket API and publishes it to Apache Kafka
using Avro serialization with Schema Registry.

This is the **ingestion layer** of a larger real-time data engineering pipeline.

## Architecture

```
┌──────────────┐      JSON       ┌──────────────────┐     Avro      ┌─────────────────┐
│   Binance    │  ──────────────→│  Kotlin Producer  │ ────────────→ │  Apache Kafka   │
│  WebSocket   │   (real-time)   │  (OkHttp + Kafka) │  (serialized) │  + Schema Reg.  │
└──────────────┘                 └──────────────────┘               └─────────────────┘
                                        │                                  │
                                  Validates &                        Per-symbol topics
                                  enriches with                      partitioned by
                                  ingestion_time                     trading symbol
                                        │
                                  Prometheus ← ── Grafana
                                  :8085/metrics    :3000
```

## Features

- **Multi-stream support** — trades and kline/candlestick streams in a single WebSocket connection
- **Per-symbol Kafka topics** — `raw.binance.trades.btcusdt`, `raw.binance.klines.btcusdt.1m`
- **Multiple kline intervals** — e.g. `1m`, `5m`, each routed to its own topic
- **Closed-candle filtering** — optionally send only finalized candles to Kafka
- **Auto topic provisioning** — creates missing Kafka topics on startup with configurable settings
- **Avro serialization** — compact binary format with schema evolution via Schema Registry
- **Micrometer metrics** — JVM, system, and application counters exposed for Prometheus
- **Grafana dashboard** — pre-provisioned dashboard for monitoring application health
- **Exponential backoff reconnection** — automatic recovery from WebSocket disconnections
- **Graceful shutdown** — flushes pending Kafka records on Ctrl+C / SIGTERM

## Tech Stack

| Component        | Technology                  | Why                                                           |
|------------------|-----------------------------|---------------------------------------------------------------|
| Language         | Kotlin 1.9 (JVM 17)         | Concise, null-safe, excellent Kafka interop                   |
| WebSocket Client | OkHttp 4                    | Lightweight, reliable, no framework overhead                  |
| Kafka Client     | kafka-clients 3.7           | Native Java producer API + AdminClient                        |
| Serialization    | Avro + Confluent Schema Reg | Schema evolution, compact binary, industry std                |
| JSON Parsing     | Jackson (Kotlin module)     | Fast, well-tested, annotation-based mapping                   |
| Config           | Typesafe Config (HOCON)     | Env-var overrides, hierarchical config                        |
| Logging          | Logback + kotlin-logging    | SLF4J with Kotlin-friendly API                                |
| Metrics          | Micrometer + Prometheus     | JVM/system/app metrics, Grafana dashboards                    |
| Infrastructure   | Docker Compose              | Kafka (KRaft), Schema Registry, Kafka UI, Prometheus, Grafana |

## Quick Start

### 1. Start infrastructure

**Single-broker (lightweight local dev):**

```bash
cd infra
docker compose up -d
```

**Multi-broker (3-node cluster with Conduktor):**

```bash
cd infra
docker compose -f full-stack.yaml --profile backend up -d
```

### 2. Run the producer

```bash
# From project root
./gradlew run
```

The application will:

1. Start a Prometheus metrics endpoint on port `8085`
2. Check Kafka for required topics and create any that are missing
3. Connect to Binance WebSocket and start streaming

### 3. Verify data is flowing

Open **Kafka UI** at [http://localhost:8080](http://localhost:8080) and check the topics.

Or use the console consumer:

```bash
docker exec -it kafka kafka-console-consumer.sh \
  --bootstrap-server localhost:9094 \
  --topic raw.binance.trades.btcusdt \
  --from-beginning
```

### 4. Monitor

- **Prometheus** — [http://localhost:9090](http://localhost:9090)
- **Grafana** — [http://localhost:3000](http://localhost:3000) (admin / admin)
    - Pre-provisioned dashboard: **Binance Kafka Producer** in the *Binance Producer* folder

### 5. Stop

- `Ctrl+C` to stop the producer (graceful shutdown flushes pending records)
- `docker compose down` to stop infrastructure
- `docker compose down -v` to also delete Kafka/Prometheus/Grafana data

## Configuration

All config is in `src/main/resources/application.conf`.

### Binance

| Setting                     | Default                             | Description                                             |
|-----------------------------|-------------------------------------|---------------------------------------------------------|
| `binance.symbols`           | `["btcusdt", "ethusdt", "solusdt"]` | Trading pairs to subscribe to (lowercase)               |
| `binance.trade-enabled`     | `true`                              | Set `false` to disable trade streams entirely           |
| `binance.kline-intervals`   | `["1m", "5m"]`                      | Kline intervals; set `[]` to disable klines             |
| `binance.kline-closed-only` | `true`                              | Only send finalized candles (skip intermediate updates) |

### Kafka

| Setting / Env Variable     | Default                 | Description                   |
|----------------------------|-------------------------|-------------------------------|
| `KAFKA_BOOTSTRAP_SERVERS`  | `localhost:9092`        | Kafka broker address          |
| `SCHEMA_REGISTRY_URL`      | `http://localhost:8081` | Confluent Schema Registry URL |
| `KAFKA_TRADE_TOPIC_PREFIX` | `raw.binance.trades`    | Trade topic prefix            |
| `KAFKA_KLINE_TOPIC_PREFIX` | `raw.binance.klines`    | Kline topic prefix            |
| `KAFKA_REPLICATION_FACTOR` | `1`                     | Topic replication factor      |

### Metrics

| Setting / Env Variable | Default | Description                         |
|------------------------|---------|-------------------------------------|
| `metrics.enabled`      | `true`  | Enable/disable Prometheus endpoint  |
| `METRICS_PORT`         | `8085`  | Port for the `/metrics` HTTP server |

### Topic naming

Topics are derived automatically from symbols and intervals:

```
raw.binance.trades.<symbol>              e.g. raw.binance.trades.btcusdt
raw.binance.klines.<symbol>.<interval>   e.g. raw.binance.klines.btcusdt.1m
```

## Metrics

The application exposes the following metrics at `http://localhost:8085/metrics`:

| Metric                                                | Type    | Description                     |
|-------------------------------------------------------|---------|---------------------------------|
| `binance_producer_kafka_records_sent_total`           | Counter | Avro records successfully sent  |
| `binance_producer_kafka_records_failed_total`         | Counter | Kafka send failures             |
| `binance_producer_websocket_messages_processed_total` | Counter | WebSocket messages processed    |
| `binance_producer_websocket_reconnects_total`         | Counter | WebSocket reconnection attempts |
| `jvm_memory_used_bytes`                               | Gauge   | JVM heap/non-heap memory usage  |
| `jvm_gc_pause_seconds`                                | Summary | GC pause duration               |
| `jvm_threads_live_threads`                            | Gauge   | Live JVM threads                |
| `process_cpu_usage` / `system_cpu_usage`              | Gauge   | CPU utilization                 |

## Design Decisions

1. **No framework** — This is a standalone JVM app, not a Spring Boot service. The
   WebSocket + Kafka producer pattern doesn't need HTTP routing or dependency injection.

2. **Avro over JSON in Kafka** — Binary format saves ~60% space vs JSON. Schema Registry
   enforces contracts between producer and downstream consumers.

3. **Per-symbol topics** — Each symbol gets its own topic for independent consumer scaling
   and retention management. Kline topics include the interval suffix.

4. **Symbol as Kafka key** — Ensures all events for the same pair go to the same
   partition, preserving per-symbol ordering for downstream aggregation.

5. **Three timestamps** — `eventTime` (Binance), `tradeTime` (exchange), `ingestionTime`
   (our producer). Enables latency tracking and event-time processing downstream.

6. **Async sends with callbacks** — The producer doesn't block the WebSocket thread.
   Failed sends are logged and counted, not retried at this layer (Kafka's built-in
   idempotent producer handles transient failures).

7. **Closed-candle filtering** — Binance pushes kline updates every ~2 seconds. With
   `kline-closed-only = true`, only the final candle is sent to Kafka, dramatically
   reducing message volume while preserving all OHLCV data.

8. **Application-managed topics** — Topics are created on startup via Kafka AdminClient
   rather than relying on a separate init container, keeping the deployment simpler.

## Project Structure

```
src/main/kotlin/com/stitch80/
├── Main.kt                          # Entry point, wiring, shutdown hook
├── config/
│   └── AppConfig.kt                 # Typesafe Config parsing (HOCON → data classes)
├── kafka/
│   ├── KafkaAvroProducer.kt         # Kafka producer with Avro serialization
│   └── KafkaTopicManager.kt         # Auto-creates missing topics on startup
├── metrics/
│   ├── AppMetrics.kt                # Micrometer registry + JVM/app counters
│   └── MetricsServer.kt             # Embedded HTTP server for /metrics endpoint
├── model/
│   └── BinanceStreamModels.kt       # Trade + Kline data classes (Jackson mapping)
├── serialization/
│   ├── TradeAvroMapper.kt           # BinanceTradeEvent → Avro GenericRecord
│   └── KlineAvroMapper.kt           # BinanceKlineEvent → Avro GenericRecord
└── websocket/
    └── BinanceWebSocketClient.kt    # WebSocket connection, routing, reconnection

src/main/resources/
├── application.conf                 # HOCON config with env-var overrides
├── logback.xml                      # Logging configuration
└── avro/
    ├── TradeEvent.avsc              # Avro schema for trade events
    └── KlineEvent.avsc              # Avro schema for kline events

infra/
├── docker-compose.yml               # Single-broker local dev stack
├── full-stack.yaml                  # Multi-broker + Conduktor stack
├── prometheus/
│   └── prometheus.yml               # Prometheus scrape configuration
└── grafana/
    ├── provisioning/
    │   ├── datasources/prometheus.yaml
    │   └── dashboards/dashboard.yaml
    └── dashboards/
        └── binance-producer.json    # Pre-built Grafana dashboard
```

## What's Next (Downstream Pipeline)

- [ ] Kafka Streams / Flink job for OHLCV candle aggregation
- [ ] Iceberg sink for raw trade archival
- [ ] TimescaleDB / ClickHouse for serving layer
- [ ] Data quality checks and dead-letter queue
