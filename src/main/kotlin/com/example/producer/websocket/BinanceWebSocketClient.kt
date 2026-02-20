package com.example.producer.websocket

import com.example.producer.config.BinanceConfig
import com.example.producer.kafka.TradeKafkaProducer
import com.example.producer.model.BinanceStreamMessage
import com.example.producer.serialization.TradeAvroMapper
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.fasterxml.jackson.module.kotlin.readValue
import mu.KotlinLogging
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong

private val logger = KotlinLogging.logger {}

/**
 * Connects to Binance WebSocket, deserializes trade events, and publishes to Kafka.
 *
 * Handles:
 * - Automatic reconnection with exponential backoff
 * - JSON deserialization with error isolation (bad messages don't kill the stream)
 * - Graceful shutdown via close()
 */
class BinanceWebSocketClient(
    private val config: BinanceConfig,
    private val kafkaProducer: TradeKafkaProducer,
    private val avroMapper: TradeAvroMapper,
) : AutoCloseable {

    private val objectMapper: ObjectMapper = jacksonObjectMapper()
    private val httpClient: OkHttpClient = OkHttpClient.Builder()
        .readTimeout(0, TimeUnit.MILLISECONDS)   // No read timeout for WebSocket
        .pingInterval(20, TimeUnit.SECONDS)       // Keep-alive pings
        .build()

    private val isRunning = AtomicBoolean(false)
    private val messageCount = AtomicLong(0)
    private var webSocket: WebSocket? = null
    private var currentReconnectDelay = config.reconnectDelayMs

    fun connect() {
        isRunning.set(true)
        doConnect()
    }

    private fun doConnect() {
        if (!isRunning.get()) return

        val url = config.buildWebSocketUrl()
        logger.info { "Connecting to Binance WebSocket: $url" }

        val request = Request.Builder()
            .url(url)
            .build()

        webSocket = httpClient.newWebSocket(request, object : WebSocketListener() {

            override fun onOpen(webSocket: WebSocket, response: Response) {
                logger.info { "WebSocket connected — subscribed to: ${config.symbols}" }
                // Reset reconnect delay on successful connection
                currentReconnectDelay = config.reconnectDelayMs
            }

            override fun onMessage(webSocket: WebSocket, text: String) {
                handleMessage(text)
            }

            override fun onClosing(webSocket: WebSocket, code: Int, reason: String) {
                logger.info { "WebSocket closing: code=$code, reason=$reason" }
                webSocket.close(1000, null)
            }

            override fun onClosed(webSocket: WebSocket, code: Int, reason: String) {
                logger.info { "WebSocket closed: code=$code, reason=$reason" }
                scheduleReconnect()
            }

            override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) {
                logger.error(t) { "WebSocket failure — response: ${response?.code}" }
                scheduleReconnect()
            }
        })
    }

    /**
     * Parses a Binance combined stream message and sends it to Kafka.
     * Errors are logged but don't crash the connection — we want the stream to keep flowing.
     */
    private fun handleMessage(text: String) {
        try {
            val ingestionTime = System.currentTimeMillis()
            val streamMessage: BinanceStreamMessage = objectMapper.readValue(text)
            val trade = streamMessage.data

            // Basic validation
            if (trade.price.toDoubleOrNull() == null || trade.price.toDouble() <= 0) {
                logger.warn { "Skipping invalid trade — price: ${trade.price}, symbol: ${trade.symbol}" }
                return
            }

            val avroRecord = avroMapper.toGenericRecord(trade, ingestionTime)
            kafkaProducer.send(trade.symbol, avroRecord)

            val count = messageCount.incrementAndGet()
            if (count % 5000 == 0L) {
                logger.debug { "Processed $count messages — latest: ${trade.symbol} @ ${trade.price}" }
            }
        } catch (e: Exception) {
            logger.error(e) { "Failed to process message: ${text.take(200)}" }
        }
    }

    /**
     * Reconnects with exponential backoff.
     * Caps at maxReconnectDelayMs to avoid absurdly long waits.
     */
    private fun scheduleReconnect() {
        if (!isRunning.get()) {
            logger.info { "Not reconnecting — shutdown in progress" }
            return
        }

        logger.info { "Reconnecting in ${currentReconnectDelay}ms..." }
        Thread.sleep(currentReconnectDelay)

        // Exponential backoff with cap
        currentReconnectDelay = (currentReconnectDelay * config.reconnectBackoffMultiplier).toLong()
            .coerceAtMost(config.maxReconnectDelayMs)

        doConnect()
    }

    fun getMessageCount(): Long = messageCount.get()

    override fun close() {
        logger.info { "Shutting down WebSocket client..." }
        isRunning.set(false)
        webSocket?.close(1000, "Client shutting down")
        httpClient.dispatcher.executorService.shutdown()
        logger.info { "WebSocket client shut down. Total messages processed: ${messageCount.get()}" }
    }
}
