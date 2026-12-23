package com.stitch80.websocket

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.stitch80.config.BinanceConfig
import com.stitch80.config.KafkaConfig
import com.stitch80.kafka.KafkaAvroProducer
import com.stitch80.kline.KlineBackfill
import com.stitch80.kline.KlineSequencer
import com.stitch80.metrics.AppMetrics
import com.stitch80.model.BinanceAggTradeStreamMessage
import com.stitch80.model.BinanceKlineStreamMessage
import com.stitch80.model.BinanceTradeEvent
import com.stitch80.model.BinanceTradeStreamMessage
import com.stitch80.serialization.KlineAvroMapper
import com.stitch80.serialization.TradeAvroMapper
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.job
import kotlinx.coroutines.launch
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
 *   btcusdt@aggTrade   → raw.binance.trades.btcusdt   (spot: btcusdt@trade)
 *   btcusdt@kline_1m   → raw.binance.klines.btcusdt.1m
 *   btcusdt@kline_5m   → raw.binance.klines.btcusdt.5m
 *
 * Handles:
 * - Automatic reconnection with exponential backoff
 * - Backfill over REST of the candles that closed while not connected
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
    private val sequencer: KlineSequencer,
    private val backfill: KlineBackfill,
    private val nanoTime: () -> Long = System::nanoTime,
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
    private val backfillScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    /** Parent of the backfills belonging to the current connection. */
    private var connectionBackfills: Job = SupervisorJob(backfillScope.coroutineContext.job)
    private var connectedAt: Long? = null

    fun connect() {
        start()
        doConnect()
    }

    internal fun start() = isRunning.set(true)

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
                connectionOpened()
                startBackfill()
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
     * Runs on the reader thread before any message of the new connection, so the series are
     * held back in time. The fetch itself runs elsewhere to keep the reader serving pings.
     */
    private fun startBackfill() {
        val generation = backfill.hold()
        connectionBackfills.cancel()
        connectionBackfills = SupervisorJob(backfillScope.coroutineContext.job)
        backfillScope.launch(connectionBackfills) { backfill.run(generation) }
    }

    /**
     * Parses a Binance combined stream message and routes it to the correct handler
     * based on the stream name (e.g. "btcusdt@trade" vs "btcusdt@kline_1m").
     * Errors are logged but don't crash the connection.
     */
    internal fun handleMessage(text: String) {
        if (!isRunning.get()) return
        try {
            val ingestionTime = System.currentTimeMillis()

            val root: JsonNode = objectMapper.readTree(text)
            val streamName = root.get("stream")?.asText() ?: run {
                logger.warn { "Message has no 'stream' field, skipping: ${text.take(200)}" }
                return
            }

            when {
                streamName.endsWith("@trade") -> handleTrade(tradeFrom(root), ingestionTime)
                streamName.endsWith("@aggTrade") -> handleTrade(aggTradeFrom(root), ingestionTime)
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

    private fun tradeFrom(root: JsonNode): BinanceTradeEvent =
        objectMapper.treeToValue(root, BinanceTradeStreamMessage::class.java).data

    private fun aggTradeFrom(root: JsonNode): BinanceTradeEvent =
        objectMapper.treeToValue(root, BinanceAggTradeStreamMessage::class.java).data.toTradeEvent()

    private fun handleTrade(trade: BinanceTradeEvent, ingestionTime: Long) {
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
            sequencer.observeForming(kline.symbol, interval, kline.kline.openTime)
                ?.let { backfillGap(it, kline.symbol, interval) }
            return
        }

        val avroRecord = klineAvroMapper.toGenericRecord(kline, ingestionTime)
        val gapGeneration = sequencer.publishFromStream(
            kline.symbol, interval, kline.kline.openTime, kline.kline.isClosed, avroRecord
        )
        gapGeneration?.let { backfillGap(it, kline.symbol, interval) }
    }

    private fun backfillGap(generation: Long, symbol: String, interval: String) {
        val series = listOf(symbol.lowercase() to interval)
        backfillScope.launch(connectionBackfills) { backfill.run(generation, series) }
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

        val delayMs = takeReconnectDelay()
        logger.info { "Reconnecting in ${delayMs}ms..." }
        metrics.wsReconnects.increment()
        Thread.sleep(delayMs)

        doConnect()
    }

    internal fun connectionOpened() {
        connectedAt = nanoTime()
    }

    /** The delay before the next attempt; advances the backoff for the one after it. */
    internal fun takeReconnectDelay(): Long {
        // A connection that drops at once must not restart the backoff: every open costs a backfill
        connectedAt?.let {
            // Monotonic: a wall clock step must not make a connection look stable or short-lived
            if (TimeUnit.NANOSECONDS.toMillis(nanoTime() - it) >= binanceConfig.stableConnectionMs) {
                currentReconnectDelay = binanceConfig.reconnectDelayMs
            }
        }
        connectedAt = null
        val delayMs = currentReconnectDelay
        currentReconnectDelay = (currentReconnectDelay * binanceConfig.reconnectBackoffMultiplier).toLong()
            .coerceAtMost(binanceConfig.maxReconnectDelayMs)
        return delayMs
    }

    fun getMessageCount(): Long = messageCount.get()

    override fun close() {
        logger.info { "Shutting down WebSocket client..." }
        isRunning.set(false)
        backfillScope.cancel()
        webSocket?.close(1000, "Client shutting down")
        httpClient.dispatcher.executorService.shutdown()
        logger.info { "WebSocket client shut down. Total messages processed: ${messageCount.get()}" }
    }
}
