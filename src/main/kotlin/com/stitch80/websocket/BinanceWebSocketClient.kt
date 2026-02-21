package com.stitch80.websocket

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.stitch80.config.BinanceConfig
import com.stitch80.config.KafkaConfig
import com.stitch80.kafka.KafkaAvroProducer
import com.stitch80.metrics.AppMetrics
import com.stitch80.model.BinanceKlineStreamMessage
import com.stitch80.model.BinanceTradeStreamMessage
import com.stitch80.serialization.KlineAvroMapper
import com.stitch80.serialization.TradeAvroMapper
import mu.KotlinLogging
import okhttp3.*
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong

/**
 * Connects to Binance combined WebSocket, deserializes trade and kline events,
 * and publishes each to its own per-symbol Kafka topic.
 *
 * Stream routing:
 *   btcusdt@trade      → raw.binance.trades.btcusdt
 *   btcusdt@kline_1m   → raw.binance.klines.btcusdt.1m
 *   btcusdt@kline_5m   → raw.binance.klines.btcusdt.5m
 *
 * Handles:
 * - Automatic reconnection with exponential backoff
 * - JSON deserialization with error isolation (bad messages don't kill the stream)
 * - Graceful shutdown via close()
 */
class BinanceWebSocketClient(
    private val binanceConfig: BinanceConfig,
    private val kafkaConfig: KafkaConfig,
    private val kafkaProducer: KafkaAvroProducer,
    private val tradeAvroMapper: TradeAvroMapper,
    private val klineAvroMapper: KlineAvroMapper,
    private val metrics: AppMetrics,
) : AutoCloseable {

    companion object {
        private val logger = KotlinLogging.logger {}
    }

    private val objectMapper: ObjectMapper = jacksonObjectMapper()
    private val httpClient: OkHttpClient = OkHttpClient.Builder()
        .readTimeout(0, TimeUnit.MILLISECONDS)   // No read timeout for WebSocket
        .pingInterval(20, TimeUnit.SECONDS)       // Keep-alive pings
        .build()

    private val isRunning = AtomicBoolean(false)
    private val messageCount = AtomicLong(0)
    private var webSocket: WebSocket? = null
    private var currentReconnectDelay = binanceConfig.reconnectDelayMs

    fun connect() {
        isRunning.set(true)
        doConnect()
    }

    private fun doConnect() {
        if (!isRunning.get()) return

        val url = binanceConfig.buildWebSocketUrl()
        logger.info { "Connecting to Binance WebSocket: $url" }

        val request = Request.Builder()
            .url(url)
            .build()

        webSocket = httpClient.newWebSocket(request, object : WebSocketListener() {

            override fun onOpen(webSocket: WebSocket, response: Response) {
                logger.info {
                    "WebSocket connected — symbols: ${binanceConfig.symbols}, " +
                            "trades: ${if (binanceConfig.tradeEnabled) "enabled" else "disabled"}, " +
                            "kline intervals: ${binanceConfig.klineIntervals.ifEmpty { listOf("none") }}, " +
                            "kline closed only: ${binanceConfig.klineClosedOnly}"
                }
                currentReconnectDelay = binanceConfig.reconnectDelayMs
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
     * Parses a Binance combined stream message and routes it to the correct handler
     * based on the stream name (e.g. "btcusdt@trade" vs "btcusdt@kline_1m").
     * Errors are logged but don't crash the connection.
     */
    private fun handleMessage(text: String) {
        if (!isRunning.get()) return
        try {
            val ingestionTime = System.currentTimeMillis()

            val root: JsonNode = objectMapper.readTree(text)
            val streamName = root.get("stream")?.asText() ?: run {
                logger.warn { "Message has no 'stream' field, skipping: ${text.take(200)}" }
                return
            }

            when {
                streamName.endsWith("@trade") -> handleTrade(root, ingestionTime)
                streamName.contains("@kline_") -> {
                    // Extract interval from stream name: "btcusdt@kline_1m" → "1m"
                    val interval = streamName.substringAfterLast("@kline_")
                    handleKline(root, ingestionTime, interval)
                }

                else -> logger.warn { "Unknown stream type '$streamName', skipping" }
            }

            val count = messageCount.incrementAndGet()
            metrics.wsMessagesProcessed.increment()
            if (count % 5000 == 0L) {
                logger.debug { "Processed $count messages — last stream: $streamName" }
            }
        } catch (e: Exception) {
            logger.error(e) { "Failed to process message: ${text.take(200)}" }
        }
    }

    private fun handleTrade(root: JsonNode, ingestionTime: Long) {
        val msg: BinanceTradeStreamMessage = objectMapper.treeToValue(root, BinanceTradeStreamMessage::class.java)
        val trade = msg.data

        if (trade.price.toDoubleOrNull() == null || trade.price.toDouble() <= 0) {
            logger.warn { "Skipping invalid trade — price: ${trade.price}, symbol: ${trade.symbol}" }
            return
        }

        val topic = kafkaConfig.tradeTopic(trade.symbol)
        val avroRecord = tradeAvroMapper.toGenericRecord(trade, ingestionTime)
        kafkaProducer.send(topic, trade.symbol, avroRecord)
    }

    private fun handleKline(root: JsonNode, ingestionTime: Long, interval: String) {
        val msg: BinanceKlineStreamMessage = objectMapper.treeToValue(root, BinanceKlineStreamMessage::class.java)
        val kline = msg.data

        // When kline-closed-only = true, skip intermediate updates and only send finalized candles
        if (binanceConfig.klineClosedOnly && !kline.kline.isClosed) {
            return
        }

        // Topic includes both symbol and interval: raw.binance.klines.btcusdt.1m
        val topic = kafkaConfig.klineTopic(kline.symbol, interval)
        val avroRecord = klineAvroMapper.toGenericRecord(kline, ingestionTime)
        kafkaProducer.send(topic, kline.symbol, avroRecord)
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
        metrics.wsReconnects.increment()
        Thread.sleep(currentReconnectDelay)

        currentReconnectDelay = (currentReconnectDelay * binanceConfig.reconnectBackoffMultiplier).toLong()
            .coerceAtMost(binanceConfig.maxReconnectDelayMs)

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
