package com.stitch80

import com.stitch80.config.AppConfig
import com.stitch80.kafka.KafkaAvroProducer
import com.stitch80.kafka.KafkaTopicManager
import com.stitch80.serialization.KlineAvroMapper
import com.stitch80.serialization.TradeAvroMapper
import com.stitch80.websocket.BinanceWebSocketClient
import mu.KotlinLogging
import java.util.concurrent.CountDownLatch

private val logger = KotlinLogging.logger {}

/**
 * Entry point for the Binance → Kafka producer.
 *
 * Startup sequence:
 *   1. Load config
 *   2. Ensure all required Kafka topics exist (create missing ones)
 *   3. Start WebSocket stream
 *   4. Block until Ctrl+C / SIGTERM, then shut down gracefully
 */
fun main() {
    logger.info { "=== Binance Kafka Producer starting ===" }

    // Load config
    val config = AppConfig.load()
    logger.info {
        "Config loaded — symbols: ${config.binance.symbols}, " +
                "kline intervals: ${config.binance.klineIntervals}, " +
                "trade topic prefix: ${config.kafka.tradeTopicPrefix}, " +
                "kline topic prefix: ${config.kafka.klineTopicPrefix}"
    }

    // Ensure all required topics exist before we start producing
    val topicManager = KafkaTopicManager(config.kafka)
    topicManager.ensureTopicsExist(config.allTopics())

    // Initialize producer components
    val tradeAvroMapper = TradeAvroMapper()
    val klineAvroMapper = KlineAvroMapper()
    val kafkaProducer = KafkaAvroProducer(config.kafka)
    val webSocketClient = BinanceWebSocketClient(
        config.binance, config.kafka, kafkaProducer, tradeAvroMapper, klineAvroMapper
    )

    // Latch to keep main thread alive (OkHttp WebSocket runs on its own threads)
    val shutdownLatch = CountDownLatch(1)

    // Register shutdown hook for graceful cleanup (Ctrl+C, docker stop, k8s SIGTERM)
    Runtime.getRuntime().addShutdownHook(Thread {
        logger.info { "Shutdown signal received — cleaning up..." }
        webSocketClient.close()
        kafkaProducer.close()
        shutdownLatch.countDown()
        logger.info { "=== Binance Kafka Producer stopped ===" }
    })

    // Start the WebSocket connection — returns immediately,
    // messages are handled asynchronously on OkHttp's threads
    webSocketClient.connect()

    logger.info { "Producer is running. Press Ctrl+C to stop." }

    // Block main thread until shutdown
    shutdownLatch.await()
}
