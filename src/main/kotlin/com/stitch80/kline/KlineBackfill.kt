package com.stitch80.kline

import com.stitch80.config.BinanceConfig
import com.stitch80.serialization.KlineAvroMapper
import com.stitch80.warmup.BinanceRestClient
import com.stitch80.warmup.BinanceRestException
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.delay
import mu.KotlinLogging
import java.time.Clock

private val logger = KotlinLogging.logger {}

/**
 * Fetches over REST the candles that closed while the stream was not connected.
 *
 * A series stays held back until its fetch succeeds, because publishing newer candles first
 * would leave a gap that can no longer be filled. Failures are therefore retried until they
 * succeed, with the delay growing up to the maximum reconnect delay.
 */
class KlineBackfill(
    private val binanceConfig: BinanceConfig,
    private val restClient: BinanceRestClient,
    private val sequencer: KlineSequencer,
    private val klineAvroMapper: KlineAvroMapper,
    private val clock: Clock = Clock.systemUTC(),
    private val sleep: suspend (Long) -> Unit = { delay(it) },
) {
    private val allSeries = binanceConfig.symbols.flatMap { symbol ->
        binanceConfig.klineIntervals.map { interval -> symbol to interval }
    }

    /** No request is made before this time: Binance asked for the wait. Outlives a reconnect. */
    @Volatile
    private var blockedUntil = 0L

    /** Holds back all series. Call before the first message of a new connection is handled. */
    fun hold(): Long = sequencer.holdForBackfill(allSeries)

    /**
     * Backfills the requested series, by default all of them, and resumes each one as soon as its
     * own fetch has succeeded.
     */
    suspend fun run(generation: Long, requested: List<Pair<String, String>> = allSeries) {
        var pending = requested
        var backoffMs = binanceConfig.reconnectDelayMs
        var retryDelayMs = 0L

        while (true) {
            val waitMs = maxOf(retryDelayMs, blockedUntil - clock.millis())
            if (waitMs > 0) sleep(waitMs)

            val failed = mutableListOf<Pair<String, String>>()

            for ((index, series) in pending.withIndex()) {
                val failure = backfill(series.first, series.second, generation) ?: continue
                failed.add(series)
                // Further requests while throttled or banned would only extend the block
                if (failure is BinanceRestException && (failure.rateLimited || failure.retryAfterMs != null)) {
                    failure.retryAfterMs?.let { blockedUntil = clock.millis() + it }
                    failed.addAll(pending.drop(index + 1))
                    break
                }
            }

            pending = failed
            if (pending.isEmpty()) return

            retryDelayMs = backoffMs
            backoffMs = (backoffMs * binanceConfig.reconnectBackoffMultiplier).toLong()
                .coerceAtMost(binanceConfig.maxReconnectDelayMs)
        }
    }

    /**
     * Waits while a candle boundary is within the margin of now. A candle closing there could
     * not yet be told from a forming one, and the stream may already be past its final update.
     * The series is held back meanwhile, so nothing overtakes it.
     */
    private suspend fun awaitBoundary(interval: String) {
        val margin = restClient.closeMarginMs
        val now = clock.millis()
        val boundary = KlineInterval.nearestBoundary(interval, now)
        if (now >= boundary - margin && now < boundary + margin) sleep(boundary + margin - now)
    }

    /** Returns null on success, otherwise why the series is still waiting. */
    private suspend fun backfill(symbol: String, interval: String, generation: Long): Exception? {
        try {
            val upTo = sequencer.publishedUpTo(symbol, interval)
            var count = 0
            if (upTo != null) {
                awaitBoundary(interval)
                // Published like a closed stream candle (isClosed = true, no warmup headers): the
                // processing core handles such a record at once, whereas it keeps an open one
                // buffered until a record with a later open time arrives
                restClient.fetchKlines(symbol, interval, upTo + 1, clock.millis()).collect { kline ->
                    val record = klineAvroMapper.toGenericRecord(kline, symbol, interval, clock.millis())
                    if (sequencer.publishClosed(symbol, interval, kline.openTime, record)) count++
                }
            }
            sequencer.resume(symbol, interval, generation)
            if (count > 0) logger.info { "Backfilled $count missed klines for $symbol:$interval" }
            return null
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            logger.error(e) { "Gap backfill failed for $symbol:$interval — will retry" }
            return e
        }
    }
}
