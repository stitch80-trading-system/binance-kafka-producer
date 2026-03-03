package com.stitch80.config

import com.typesafe.config.Config
import com.typesafe.config.ConfigFactory

data class BinanceConfig(
    val baseUrl: String,
    val symbols: List<String>,
    val tradeEnabled: Boolean,
    val klineIntervals: List<String>,
    val klineClosedOnly: Boolean,
    val reconnectDelayMs: Long,
    val maxReconnectDelayMs: Long,
    val reconnectBackoffMultiplier: Double,
) {
    /**
     * Builds the full WebSocket URL for all enabled streams.
     * Trade streams are included only when tradeEnabled = true.
     * Kline streams are included for each configured interval (empty list = none).
     * Example: wss://stream.binance.com:9443/stream?streams=btcusdt@trade/btcusdt@kline_1m/btcusdt@kline_5m/...
     */
    fun buildWebSocketUrl(): String {
        val tradeStreams = if (tradeEnabled) symbols.map { "${it}@trade" } else emptyList()
        val klineStreams = symbols.flatMap { symbol ->
            klineIntervals.map { interval -> "${symbol}@kline_${interval}" }
        }
        val streams = (tradeStreams + klineStreams).joinToString("/")
        return "${baseUrl}?streams=${streams}"
    }
}

/** Settings used when the application auto-creates missing Kafka topics on startup. */
data class TopicConfig(
    val partitions: Int,
    val replicationFactor: Short,
    val retentionMs: Long,
    val cleanupPolicy: String,
)

data class KafkaConfig(
    val bootstrapServers: String,
    val schemaRegistryUrl: String,
    val tradeTopicPrefix: String,
    val klineTopicPrefix: String,
    val acks: String,
    val retries: Int,
    val lingerMs: Int,
    val batchSize: Int,
    val compressionType: String,
    val topicConfig: TopicConfig,
) {
    /** Returns the per-symbol trade topic, e.g. raw.binance.trades.btcusdt */
    fun tradeTopic(symbol: String) =
        "$tradeTopicPrefix.${symbol.lowercase()}"

    /** Returns the per-symbol, per-interval kline topic, e.g. raw.binance.klines.btcusdt.1m */
    fun klineTopic(symbol: String, interval: String) =
        "$klineTopicPrefix.${symbol.lowercase()}.$interval"
}

data class MetricsConfig(
    val enabled: Boolean,
    val port: Int,
)

/**
 * Warmup configuration for pre-loading historical candles from Binance REST API
 * before starting the WebSocket connection. Seeds indicator state in the
 * downstream processing-core so indicators are not cold on startup.
 */
data class WarmupConfig(
    val enabled: Boolean,
    val startOffset: String,
    val restBaseUrl: String,
    val klinesPath: String,
    val batchSize: Int,
    val requestDelayMs: Long,
)

data class AppConfig(
    val binance: BinanceConfig,
    val kafka: KafkaConfig,
    val metrics: MetricsConfig,
    val warmup: WarmupConfig,
) {
    /**
     * Returns every Kafka topic this application will produce to,
     * derived from the configured symbols and kline intervals.
     * Used by KafkaTopicManager to ensure all topics exist on startup.
     */
    fun allTopics(): List<String> {
        val tradeTopics = if (binance.tradeEnabled) binance.symbols.map { kafka.tradeTopic(it) } else emptyList()
        val klineTopics = binance.symbols.flatMap { symbol ->
            binance.klineIntervals.map { interval -> kafka.klineTopic(symbol, interval) }
        }
        return tradeTopics + klineTopics
    }

    companion object {
        fun load(): AppConfig {
            val config: Config = ConfigFactory.load()
            val app = config.getConfig("app")

            val binance = app.getConfig("binance").let { b ->
                BinanceConfig(
                    baseUrl = b.getString("base-url"),
                    symbols = b.getStringList("symbols"),
                    tradeEnabled = b.getBoolean("trade-enabled"),
                    klineIntervals = b.getStringList("kline-intervals"),
                    klineClosedOnly = b.getBoolean("kline-closed-only"),
                    reconnectDelayMs = b.getLong("reconnect-delay-ms"),
                    maxReconnectDelayMs = b.getLong("max-reconnect-delay-ms"),
                    reconnectBackoffMultiplier = b.getDouble("reconnect-backoff-multiplier"),
                )
            }

            val kafka = app.getConfig("kafka").let { k ->
                val topicConfig = k.getConfig("topics").let { t ->
                    TopicConfig(
                        partitions = t.getInt("partitions"),
                        replicationFactor = t.getInt("replication-factor").toShort(),
                        retentionMs = t.getLong("retention-ms"),
                        cleanupPolicy = t.getString("cleanup-policy"),
                    )
                }
                KafkaConfig(
                    bootstrapServers = k.getString("bootstrap-servers"),
                    schemaRegistryUrl = k.getString("schema-registry-url"),
                    tradeTopicPrefix = k.getString("trade-topic-prefix"),
                    klineTopicPrefix = k.getString("kline-topic-prefix"),
                    acks = k.getString("acks"),
                    retries = k.getInt("retries"),
                    lingerMs = k.getInt("linger-ms"),
                    batchSize = k.getInt("batch-size"),
                    compressionType = k.getString("compression-type"),
                    topicConfig = topicConfig,
                )
            }

            val metrics = app.getConfig("metrics").let { m ->
                MetricsConfig(
                    enabled = m.getBoolean("enabled"),
                    port = m.getInt("port"),
                )
            }

            val warmup = app.getConfig("warmup").let { w ->
                WarmupConfig(
                    enabled = w.getBoolean("enabled"),
                    startOffset = w.getString("start-offset"),
                    restBaseUrl = w.getString("rest-base-url"),
                    klinesPath = w.getString("klines-path"),
                    batchSize = w.getInt("batch-size"),
                    requestDelayMs = w.getLong("request-delay-ms"),
                )
            }

            return AppConfig(binance = binance, kafka = kafka, metrics = metrics, warmup = warmup)
        }
    }
}
