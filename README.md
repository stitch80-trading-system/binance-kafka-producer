# Binance → Kafka Real-Time Trade Producer

A pure Kotlin application that streams real-time cryptocurrency trade data from the
Binance WebSocket API and publishes it to Apache Kafka using Avro serialization with
Schema Registry.

This is the **ingestion layer** of a larger real-time data engineering pipeline.

## Architecture

```
┌──────────────┐      JSON       ┌──────────────────┐     Avro      ┌─────────────────┐
│   Binance    │  ──────────────→│  Kotlin Producer  │ ────────────→ │  Apache Kafka   │
│  WebSocket   │   (real-time)   │  (OkHttp + Kafka) │  (serialized) │  + Schema Reg.  │
└──────────────┘                 └──────────────────┘               └─────────────────┘
                                        │                                  │
                                  Validates &                        Partitioned by
                                  enriches with                      trading symbol
                                  ingestion_time
```

## Tech Stack

| Component         | Technology                  | Why                                          |
|-------------------|-----------------------------|----------------------------------------------|
| Language          | Kotlin 1.9 (JVM 17)        | Concise, null-safe, excellent Kafka interop   |
| WebSocket Client  | OkHttp 4                    | Lightweight, reliable, no framework overhead  |
| Kafka Client      | kafka-clients 3.7           | Native Java producer API                      |
| Serialization     | Avro + Confluent Schema Reg | Schema evolution, compact binary, industry std|
| JSON Parsing      | Jackson (Kotlin module)     | Fast, well-tested, annotation-based mapping   |
| Config            | Typesafe Config (HOCON)     | Env-var overrides, hierarchical config        |
| Logging           | Logback + kotlin-logging    | SLF4J with Kotlin-friendly API                |
| Infrastructure    | Docker Compose              | Kafka (KRaft), Schema Registry, Kafka UI      |

## Quick Start

### 1. Start infrastructure
```bash
cd infra
docker compose up -d
```

Wait for Kafka to be healthy (~15s), then verify topics were created:
```bash
docker compose logs kafka-init
```

### 2. Run the producer
```bash
# From project root
./gradlew run
```

### 3. Verify data is flowing

Open Kafka UI at **http://localhost:8080** and check the `raw.binance.trades` topic.

Or use the console consumer:
```bash
docker exec -it kafka kafka-console-consumer.sh \
  --bootstrap-server localhost:9094 \
  --topic raw.binance.trades \
  --from-beginning
```

### 4. Stop
- `Ctrl+C` to stop the producer (graceful shutdown flushes pending records)
- `docker compose down` to stop infrastructure
- `docker compose down -v` to also delete Kafka data

## Configuration

All config is in `src/main/resources/application.conf`. Key settings can be
overridden via environment variables:

| Env Variable              | Default                | Description              |
|---------------------------|------------------------|--------------------------|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092`       | Kafka broker address     |
| `SCHEMA_REGISTRY_URL`     | `http://localhost:8081` | Schema Registry URL     |
| `KAFKA_TOPIC`             | `raw.binance.trades`   | Target Kafka topic       |

## Design Decisions

1. **No framework** — This is a standalone JVM app, not a Spring Boot service. The
   WebSocket + Kafka producer pattern doesn't need HTTP routing or dependency injection.

2. **Avro over JSON in Kafka** — Binary format saves ~60% space vs JSON. Schema Registry
   enforces contracts between producer and downstream consumers.

3. **Symbol as Kafka key** — Ensures all trades for the same pair go to the same
   partition, preserving per-symbol ordering for downstream aggregation.

4. **Three timestamps** — `eventTime` (Binance), `tradeTime` (exchange), `ingestionTime`
   (our producer). Enables latency tracking and event-time processing downstream.

5. **Async sends with callbacks** — The producer doesn't block the WebSocket thread.
   Failed sends are logged and counted, not retried at this layer (Kafka's built-in
   idempotent producer handles transient failures).

6. **Exponential backoff reconnection** — WebSocket connections drop. We reconnect
   automatically with capped backoff to avoid hammering Binance on outages.

## What's Next (Downstream Pipeline)

- [ ] Kafka Streams / Flink job for OHLCV candle aggregation
- [ ] Iceberg sink for raw trade archival
- [ ] TimescaleDB / ClickHouse for serving layer
- [ ] Grafana dashboard for real-time visualization
- [ ] Data quality checks and dead-letter queue
