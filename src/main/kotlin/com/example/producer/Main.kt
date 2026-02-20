package com.example.producer

import com.example.producer.config.AppConfig
import com.example.producer.kafka.TradeKafkaProducer
import com.example.producer.serialization.TradeAvroMapper
import com.example.producer.websocket.BinanceWebSocketClient
import mu.KotlinLogging
import java.util.concurrent.CountDownLatch

private val logger = KotlinLogging.logger {}

/**
 * Entry point for the Binance → Kafka producer.
 *
 * Wires up all components, starts the WebSocket connection, and blocks until
 * a shutdown signal (Ctrl+C / SIGTERM) is received. Then gracefully closes
 * everything in reverse order.
 */
fun main() {
    logger.info { "=== Binance Kafka Producer starting ===" }

    // Load config
    val config = AppConfig.load()
    logger.info { "Config loaded — symbols: ${config.binance.symbols}, topic: ${config.kafka.topic}" }

    // Initialize components
    val avroMapper = TradeAvroMapper()
    val kafkaProducer = TradeKafkaProducer(config.kafka)
    val webSocketClient = BinanceWebSocketClient(config.binance, kafkaProducer, avroMapper)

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

    // Start the WebSocket connection — this returns immediately,
    // messages are handled asynchronously on OkHttp's threads
    webSocketClient.connect()

    logger.info { "Producer is running. Press Ctrl+C to stop." }

    // Block main thread until shutdown
    shutdownLatch.await()
}
