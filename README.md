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
    R[Binance USDT-M futures REST] -- "warmup and gap backfill: /fapi/v1/klines" --> A[Producer]
    W[Binance USDT-M futures WebSocket] -- "combined stream" --> A
    A -- "Avro" --> K[(Kafka)]
    A -. schema .-> SR[Schema Registry]
    K -- "raw.binance.klines.*" --> P[Processing core]
    A -- ":8085/metrics" --> M[Prometheus]
```

## Features

- **Kline and trade streams** on one combined WebSocket connection (trades are off by default)
- **USDT-M perpetual futures by default**, the market the historical loader reads; spot is a setting
- **REST warmup** — loads recent candles before streaming so downstream indicators are not cold
- **Gap backfill** — on every connection, candles that closed while disconnected are fetched over
  REST first; within one run of the process, no closed candle is published twice or out of order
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
4. Connect to the Binance WebSocket, backfill the candles missed since the last published one, and stream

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

The build runs the unit tests, which need no network or Kafka. CI runs the same command.

## Configuration

All config is in `src/main/resources/application.conf`.

### Binance

| Setting                     | Default                             | Description                                             |
|-----------------------------|-------------------------------------|---------------------------------------------------------|
| `binance.market`            | `usdm-futures`                      | `usdm-futures` or `spot` (env `BINANCE_MARKET`)          |
| `binance.base-url`          | from `binance.market`               | Override of the combined stream endpoint                |
| `binance.symbols`           | `["btcusdt", "ethusdt", "solusdt"]` | Trading pairs to subscribe to (lowercase)               |
| `binance.trade-enabled`     | `false`                             | Set `true` to enable trade streams                      |
| `binance.kline-intervals`   | `[1h, 4h, 1d]`                      | Kline intervals; set `[]` to disable klines             |
| `binance.kline-closed-only` | `true`                              | Only send finalized candles (skip intermediate updates) |

The market selects the endpoints:

| `binance.market` | WebSocket                                 | REST klines                             | Trade stream |
|------------------|-------------------------------------------|-----------------------------------------|--------------|
| `usdm-futures`   | `wss://fstream.binance.com/market/stream` | `https://fapi.binance.com/fapi/v1/klines` | `@aggTrade`  |
| `spot`           | `wss://stream.binance.com:9443/stream`    | `https://api.binance.com/api/v3/klines`   | `@trade`     |

On futures, a trade record is an aggregate trade (fills with the same price and taking side,
aggregated every 100 ms):
`tradeId` is the aggregate trade ID, and `buyerOrderId` and `sellerOrderId` are `-1` because the
stream does not carry them.

Reconnects use `binance.reconnect-delay-ms`, `binance.max-reconnect-delay-ms` and
`binance.reconnect-backoff-multiplier`; a failing gap backfill is retried with the same delays
until it succeeds, and closed candles of that symbol and interval are held back meanwhile. The
delay returns to its initial value only after a connection that lasted
`binance.stable-connection-ms` (`60000`). A closed stream candle that skips the next expected one
also triggers a backfill before it is published, as does a forming candle that skips it.

### Warmup

| Setting / Env Variable                             | Default                   | Description                                   |
|----------------------------------------------------|---------------------------|-----------------------------------------------|
| `WARMUP_ENABLED`                                   | `true`                    | Load history before streaming                 |
| `WARMUP_START_OFFSET`                              | `150d`                    | Days back (`30d`) or an ISO timestamp         |
| `BINANCE_REST_BASE_URL`                            | from `binance.market`     | Override of the REST host (same market)       |
| `warmup.klines-path`                               | from `binance.market`     | Override of the klines path                   |
| `warmup.batch-size`                                | `1000`                    | Rows per request                              |
| `WARMUP_REQUEST_DELAY_MS`                          | `150`                     | Delay between any two REST requests           |
| `WARMUP_MAX_ATTEMPTS`                              | `5`                       | Attempts per request before giving up         |
| `WARMUP_RETRY_DELAY_MS`                            | `1000`                    | First retry delay; doubles, at most 30 s      |
| `WARMUP_MAX_RETRY_AFTER_MS`                        | `300000`                  | A longer `Retry-After` fails the request      |
| `WARMUP_CLOSE_MARGIN_MS`                           | `2000`                    | Age a REST candle's close needs to count      |

Warmup records carry an `X-Warmup` header, and the first of each symbol and interval also
`X-Warmup-Reset`. The still-open candle is skipped, as is one that closed within the close
margin; the gap backfill fetches that one once the margin has passed.

Network errors, HTTP 5xx and HTTP 429 (waiting at least `Retry-After`) are retried; HTTP 418
(IP ban) and other 4xx fail at once. A `Retry-After` above the cap fails warmup; the gap backfill
logs it and waits the whole requested time before its next request, holding candles back meanwhile. The REST settings also apply to the gap backfill.
A failed startup logs the error and exits with status 1.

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

7. **Closed-candle filtering** — Binance pushes kline updates several times a second. With
   `kline-closed-only = true`, only the final candle is sent to Kafka, dramatically
   reducing message volume while preserving all OHLCV data.

8. **Application-managed topics** — Topics are created on startup via Kafka AdminClient
   rather than relying on a separate init container, keeping the deployment simpler.

## Project Structure

```
src/main/kotlin/com/stitch80/
├── Main.kt                          # Entry point, wiring, shutdown hook
├── config/
│   ├── AppConfig.kt                 # Typesafe Config parsing (HOCON → data classes)
│   └── Market.kt                    # Spot / USDT-M futures endpoints
├── kafka/
│   ├── KafkaAvroProducer.kt         # Kafka producer with Avro serialization
│   └── KafkaTopicManager.kt         # Auto-creates missing topics on startup
├── kline/
│   ├── KlineBackfill.kt             # Fetches candles missed while disconnected
│   └── KlineSequencer.kt            # Publishes each closed candle once, in order
├── metrics/
│   ├── AppMetrics.kt                # Micrometer registry + JVM/app counters
│   └── MetricsServer.kt             # Embedded HTTP server for /metrics endpoint
├── model/
│   └── BinanceStreamModels.kt       # Trade + Kline data classes (Jackson mapping)
├── serialization/
│   ├── TradeAvroMapper.kt           # BinanceTradeEvent → Avro GenericRecord
│   └── KlineAvroMapper.kt           # BinanceKlineEvent → Avro GenericRecord
├── warmup/
│   ├── BinanceRestClient.kt         # Paginated REST kline fetch with retries
│   ├── BinanceRestException.kt      # Failed request: retryable, rate limited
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

## Switching markets

Spot and futures use the same topics, keys and schema, so nothing downstream can tell them apart.
The default is `usdm-futures`: upgrading a spot deployment without setting `BINANCE_MARKET=spot`
**is** a switch. The processing core finds its spot-built state, skips the futures warmup and feeds
futures candles into spot-built indicators, without logging anything. The producer logs the active
market and its URLs at `WARN` on startup.

To switch deliberately:

1. Stop the producer and the processing core.
2. Delete the `raw.binance.klines.*` topics, and `raw.binance.trades.*` if trades are enabled; the
   producer recreates them. On the
   [devops](https://github.com/stitch80-trading-system/devops) development stack, per topic:

   ```bash
   docker exec kafka-connect kafka-topics --bootstrap-server kafka-1:9090 --delete --topic raw.binance.klines.btcusdt.1h
   ```

3. Clear the processing core's **real-time** state: its `indicator-state` store under
   `KAFKA_STATE_DIR` (default `/tmp/kafka-streams`) and the
   `<application id>-indicator-state-changelog` topic (application id
   `trading-data-processing-core` by default). The same application holds the backtest store,
   `indicator-state-backtest`, and its changelog; leave those, so do not wipe everything belonging to
   the application. The real-time store is shared with other exchanges' series, which must be
   warmed up again as well. How to remove the local store depends on the deployment.
4. Deal with the Binance rows already in `enriched_klines`: they are keyed by symbol, interval and
   open time, so warmup overwrites at most the period it covers and older spot rows remain. Delete
   or archive them as your database setup requires.
5. Start the processing core, then the producer with warmup enabled.

## Known limitations

- With `binance.kline-closed-only = false` the processing core computes each candle twice: it
  buffers the open updates, handles the closed record directly, and then handles the buffered
  copy again when the next candle starts. After a reconnect in the middle of a candle, that second
  pass can use stale partial values. Keep the default when it is the consumer.
- Candles that close while the producer process is down never reach a processing core that already
  has state: on restart they are sent only as `X-Warmup` records, which it skips when state exists,
  and the backfill starts after them. The same applies to a warmup that fails partway and is
  restarted. The producer also does not remember across restarts what it has published.
- A closed candle counts as published once it is handed to the Kafka producer. If Kafka then
  fails to deliver it, the failure is logged and counted, but the candle is not fetched again.

## License

[MIT](LICENSE)
