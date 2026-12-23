# Binance → Kafka Real-Time Producer

[![CI](https://github.com/stitch80-trading-system/binance-kafka-producer/actions/workflows/ci.yml/badge.svg?branch=develop)](https://github.com/stitch80-trading-system/binance-kafka-producer/actions/workflows/ci.yml)

> [!WARNING]
> **Portfolio project. Not for real trading.**
> This repository is part of a trading system built as a systems-engineering example.
> It is not financial advice and must not be used to trade real money. The strategy it
> implements was reviewed and **failed** its own pre-registered test
> ([review](https://github.com/stitch80-trading-system/docs/blob/main/reports/2026-12-22-ema-wave-go-no-go-review.md)).
> The system only generates signals; it contains no order-execution code. It is provided
> as is, with no warranty, and the author accepts no liability for any use of it.

A pure Kotlin application that streams real-time cryptocurrency trade and kline
(candlestick) data from the Binance WebSocket API and publishes it to Apache Kafka
using Avro serialization with Schema Registry.

This is the **ingestion layer** of a larger real-time data engineering pipeline.

## Architecture

```mermaid
flowchart LR
    R[Binance spot REST] -- "warmup: /api/v3/klines" --> A[Producer]
    W[Binance spot WebSocket] -- "combined stream" --> A
    A -- "Avro" --> K[(Kafka)]
    A -. schema .-> SR[Schema Registry]
    K -- "raw.binance.klines.*" --> P[Processing core]
    A -- ":8085/metrics" --> M[Prometheus]
```

## Features

- **Kline and trade streams** on one combined WebSocket connection (trades are off by default)
- **REST warmup** — loads recent candles before streaming so downstream indicators are not cold
- **Per-symbol Kafka topics** — `raw.binance.klines.btcusdt.1h`, `raw.binance.trades.btcusdt`
- **Closed-candle filtering** — by default only finalized candles are sent
- **Topic provisioning** — missing topics are created on startup
- **Avro serialization** with Confluent Schema Registry
- **Micrometer metrics** — JVM, system and application counters in Prometheus format
- **Reconnection** with exponential backoff
- **Graceful shutdown** — flushes pending Kafka records on Ctrl+C / SIGTERM

## Tech Stack

| Component        | Technology                  | Why                                                           |
|------------------|-----------------------------|---------------------------------------------------------------|
| Language         | Kotlin 1.9 (JVM 17)         | Concise, null-safe, excellent Kafka interop                   |
| WebSocket Client | OkHttp 4                    | Lightweight, reliable, no framework overhead                  |
| Kafka Client     | kafka-clients 3.9           | Native Java producer API + AdminClient                        |
| Serialization    | Avro + Confluent Schema Reg | Schema evolution, compact binary, industry std                |
| JSON Parsing     | Jackson (Kotlin module)     | Fast, well-tested, annotation-based mapping                   |
| Config           | Typesafe Config (HOCON)     | Env-var overrides, hierarchical config                        |
| Logging          | Logback + kotlin-logging    | SLF4J with Kotlin-friendly API                                |
| Metrics          | Micrometer + Prometheus     | JVM/system/app metrics, Grafana dashboards                    |
| Infrastructure   | Docker Compose (devops)     | Kafka (KRaft), Schema Registry, Conduktor, Prometheus, Grafana |

## Quick Start

It needs a JDK 17 toolchain, a Kafka broker and a Confluent Schema Registry.

### 1. Start infrastructure

The Compose stacks, Prometheus scrape config and Grafana dashboard live in the
[devops repository](https://github.com/stitch80-trading-system/devops). Clone it next to this one and follow its README (it needs a
`.env` file and an Alertmanager config before the first start):

```bash
cd ../devops/docker
docker compose -f full-stack.yaml up -d
```

### 2. Run the producer

```bash
# From this repository
./gradlew run
```

The application will:

1. Start a Prometheus metrics endpoint on port `8085`
2. Create any missing Kafka topics
3. Load historical klines from the Binance REST API (150 days by default)
4. Connect to the Binance WebSocket and stream

### 3. Verify and monitor

- **Conduktor** — [http://localhost:8088](http://localhost:8088), to browse the topics
- **Prometheus** — [http://localhost:9090](http://localhost:9090)
- **Grafana** — [http://localhost:3000](http://localhost:3000), dashboard **Binance Kafka Producer**
  (credentials are set in the devops `.env`)

### 4. Stop

`Ctrl+C` stops the producer and flushes pending records. `docker compose -f full-stack.yaml down`
in `devops/docker` stops the infrastructure.

### Build and test

```bash
./gradlew build
```

The repository has no automated tests; CI only checks that it builds.

## Configuration

All config is in `src/main/resources/application.conf`.

### Binance

| Setting                     | Default                             | Description                                             |
|-----------------------------|-------------------------------------|---------------------------------------------------------|
| `binance.base-url`          | `wss://stream.binance.com:9443/stream` | Combined stream endpoint                             |
| `binance.symbols`           | `["btcusdt", "ethusdt", "solusdt"]` | Trading pairs to subscribe to (lowercase)               |
| `binance.trade-enabled`     | `false`                             | Set `true` to enable trade streams                      |
| `binance.kline-intervals`   | `[1h, 4h, 1d]`                      | Kline intervals; set `[]` to disable klines             |
| `binance.kline-closed-only` | `true`                              | Only send finalized candles (skip intermediate updates) |

### Warmup

| Setting / Env Variable                             | Default                   | Description                                   |
|----------------------------------------------------|---------------------------|-----------------------------------------------|
| `WARMUP_ENABLED`                                   | `true`                    | Load history before streaming                 |
| `WARMUP_START_OFFSET`                              | `150d`                    | Days back (`30d`) or an ISO timestamp         |
| `BINANCE_REST_BASE_URL`                            | `https://api.binance.com` | REST host; the path is `/api/v3/klines`       |
| `warmup.batch-size`                                | `1000`                    | Rows per request                              |
| `WARMUP_REQUEST_DELAY_MS`                          | `100`                     | Delay between pages                           |

Warmup records carry an `X-Warmup` header, and the first of each symbol and interval also
`X-Warmup-Reset`. The still-open candle is skipped.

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
raw.binance.klines.<symbol>.<interval>   e.g. raw.binance.klines.btcusdt.1h
```

Created topics have 3 partitions, replication factor 1 and 7 days of retention. The Avro
schemas are [`KlineEvent.avsc`](src/main/resources/avro/KlineEvent.avsc) and
[`TradeEvent.avsc`](src/main/resources/avro/TradeEvent.avsc).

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

2. **Avro over JSON in Kafka** — Compact binary format. Schema Registry enforces contracts
   between producer and downstream consumers.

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
├── warmup/
│   ├── BinanceRestClient.kt         # Paginated REST kline fetch
│   ├── KlineRestResponse.kt         # REST kline row
│   └── WarmupService.kt             # Publishes history before streaming
└── websocket/
    └── BinanceWebSocketClient.kt    # WebSocket connection, routing, reconnection

src/main/resources/
├── application.conf                 # HOCON config with env-var overrides
├── logback.xml                      # Logging configuration
└── avro/
    ├── TradeEvent.avsc              # Avro schema for trade events
    └── KlineEvent.avsc              # Avro schema for kline events
```

## Known limitations

- The WebSocket and the warmup use Binance **spot** endpoints, while the
  [historical loader](https://github.com/stitch80-trading-system/binance-historical-data-loader)
  uses USDT-M **futures**. Spot and perpetual prices differ, so backfilled and live data are
  not the same instrument.
- Candles that close while the WebSocket is disconnected are not backfilled on reconnect.
- A failed warmup request aborts startup; there is no retry.

## License

[MIT](LICENSE)
