package com.stitch80

import com.stitch80.config.AppConfig
import com.stitch80.kafka.KafkaAvroProducer
import com.stitch80.kafka.KafkaTopicManager
import com.stitch80.metrics.AppMetrics
import com.stitch80.metrics.MetricsServer
import com.stitch80.serialization.KlineAvroMapper
import com.stitch80.serialization.TradeAvroMapper
import com.stitch80.warmup.WarmupService
import com.stitch80.websocket.BinanceWebSocketClient
import mu.KotlinLogging
import java.util.concurrent.CountDownLatch

private val logger = KotlinLogging.logger {}

/**
 * Entry point for the Binance → Kafka producer.
 *
 * Startup sequence:
 *   1. Load config
 *   2. Start metrics server (Prometheus scrape endpoint)
 *   3. Ensure all required Kafka topics exist (create missing ones)
 *   4. Warmup (if enabled): pre-load historical klines from Binance REST API
 *   5. Start WebSocket stream
 *   6. Block until Ctrl+C / SIGTERM, then shut down gracefully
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

    // Initialize application metrics (JVM + system + app counters)
    val appMetrics = AppMetrics()

    // Start the Prometheus HTTP server if enabled
    val metricsServer = MetricsServer(appMetrics.registry, config.metrics.port)
    if (config.metrics.enabled) {
        metricsServer.start()
    } else {
        logger.info { "Metrics server disabled (metrics.enabled = false)" }
    }

    // Ensure all required topics exist before we start producing
    val topicManager = KafkaTopicManager(config.kafka)
    topicManager.ensureTopicsExist(config.allTopics())

    // Initialize producer components
    val tradeAvroMapper = TradeAvroMapper()
    val klineAvroMapper = KlineAvroMapper()
    val kafkaProducer = KafkaAvroProducer(config.kafka, appMetrics)

    // Warmup phase: pre-load historical candles from Binance REST API
    // so downstream indicators are not cold when WebSocket starts.
    // Runs synchronously — completes and flushes before WebSocket connects.
    if (config.warmup.enabled) {
        logger.info { "Starting warmup phase..." }
        WarmupService(config.warmup, config.kafka, kafkaProducer, klineAvroMapper, appMetrics)
            .execute(config.binance.symbols, config.binance.klineIntervals)
        logger.info { "Warmup complete. Starting WebSocket..." }
    }

    val webSocketClient = BinanceWebSocketClient(
        config.binance, config.kafka, kafkaProducer, tradeAvroMapper, klineAvroMapper, appMetrics
    )

    // Latch to keep main thread alive (OkHttp WebSocket runs on its own threads)
    val shutdownLatch = CountDownLatch(1)

    // Register shutdown hook for graceful cleanup (Ctrl+C, docker stop, k8s SIGTERM)
    Runtime.getRuntime().addShutdownHook(Thread {
        logger.info { "Shutdown signal received — cleaning up..." }
        webSocketClient.close()
        kafkaProducer.close()
        metricsServer.close()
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
