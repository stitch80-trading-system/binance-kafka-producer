package com.example.producer.config

import com.typesafe.config.Config
import com.typesafe.config.ConfigFactory

data class BinanceConfig(
    val baseUrl: String,
    val symbols: List<String>,
    val streamType: String,
    val reconnectDelayMs: Long,
    val maxReconnectDelayMs: Long,
    val reconnectBackoffMultiplier: Double,
) {
    /**
     * Builds the full WebSocket URL with combined streams.
     * Example: wss://stream.binance.com:9443/stream?streams=btcusdt@trade/ethusdt@trade
     */
    fun buildWebSocketUrl(): String {
        val streams = symbols.joinToString("/") { "${it}@${streamType}" }
        return "${baseUrl}?streams=${streams}"
    }
}

data class KafkaConfig(
    val bootstrapServers: String,
    val schemaRegistryUrl: String,
    val topic: String,
    val acks: String,
    val retries: Int,
    val lingerMs: Int,
    val batchSize: Int,
    val compressionType: String,
)

data class AppConfig(
    val binance: BinanceConfig,
    val kafka: KafkaConfig,
) {
    companion object {
        fun load(): AppConfig {
            val config: Config = ConfigFactory.load()
            val app = config.getConfig("app")

            val binance = app.getConfig("binance").let { b ->
                BinanceConfig(
                    baseUrl = b.getString("base-url"),
                    symbols = b.getStringList("symbols"),
                    streamType = b.getString("stream-type"),
                    reconnectDelayMs = b.getLong("reconnect-delay-ms"),
                    maxReconnectDelayMs = b.getLong("max-reconnect-delay-ms"),
                    reconnectBackoffMultiplier = b.getDouble("reconnect-backoff-multiplier"),
                )
            }

            val kafka = app.getConfig("kafka").let { k ->
                KafkaConfig(
                    bootstrapServers = k.getString("bootstrap-servers"),
                    schemaRegistryUrl = k.getString("schema-registry-url"),
                    topic = k.getString("topic"),
                    acks = k.getString("acks"),
                    retries = k.getInt("retries"),
                    lingerMs = k.getInt("linger-ms"),
                    batchSize = k.getInt("batch-size"),
                    compressionType = k.getString("compression-type"),
                )
            }

            return AppConfig(binance = binance, kafka = kafka)
        }
    }
}
