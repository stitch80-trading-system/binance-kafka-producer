package com.stitch80.warmup

import com.fasterxml.jackson.databind.ObjectMapper
import com.stitch80.config.WarmupConfig
import com.stitch80.kline.KlineInterval
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import mu.KotlinLogging
import okhttp3.HttpUrl.Companion.toHttpUrl
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.Response
import java.io.IOException
import java.util.concurrent.TimeUnit

private val logger = KotlinLogging.logger {}

/**
 * Fetches historical klines from the Binance REST API with automatic pagination.
 * Transient failures are retried with backoff, up to [WarmupConfig.maxAttempts] per page.
 *
 * Binance API endpoint: GET /fapi/v1/klines (spot: GET /api/v3/klines)
 *   - max records per call: 1500 on futures, 1000 on spot
 *   - paginates by advancing startTime past the last candle's closeTime
 *   - returns klines as JSON arrays (not objects)
 *
 * Docs: https://developers.binance.com/docs/derivatives/usds-margined-futures/market-data/rest-api/Kline-Candlestick-Data
 */
class BinanceRestClient(
    private val config: WarmupConfig,
    private val sleep: suspend (Long) -> Unit = { delay(it) },
) {
    private val objectMapper = ObjectMapper()
    private val httpClient = OkHttpClient.Builder()
        .connectTimeout(10, TimeUnit.SECONDS)
        .readTimeout(30, TimeUnit.SECONDS)
        .build()
    private val pacing = Mutex()
    private var hasRequested = false

    val closeMarginMs: Long get() = config.closeMarginMs

    /**
     * Fetches all closed klines for the given symbol and interval between [startTime] and [endTime].
     *
     * Returns a lazy [Sequence] that paginates automatically. Each page makes one HTTP call
     * with a configurable delay between pages for rate limiting.
     *
     * A candle is returned only if it closed more than [closeMarginMs] before [endTime]; the
     * others may still be forming on Binance's clock.
     *
     * @param symbol Trading pair in uppercase, e.g. "BTCUSDT"
     * @param interval Kline interval, e.g. "1h", "5h", "1d"
     * @param startTime Start of the range (inclusive, ms since epoch)
     * @param endTime Current time, ms since epoch
     */
    fun fetchKlines(
        symbol: String,
        interval: String,
        startTime: Long,
        endTime: Long,
    ): Flow<KlineRestResponse> = flow {
        var cursor = startTime
        var pageCount = 0

        while (cursor < endTime) {
            // A request for fewer than 100 rows has the lowest weight, so ask for no more than the range holds
            val rows = (endTime - cursor) / KlineInterval.shortestMillis(interval) + 2
            val limit = rows.coerceAtMost(config.batchSize.toLong()).toInt()
            val klines = fetchPage(symbol.uppercase(), interval, cursor, endTime, limit)
            if (klines.isEmpty()) break

            pageCount++
            var yieldedCount = 0

            for (kline in klines) {
                if (kline.closeTime + closeMarginMs >= endTime) continue

                emit(kline)
                yieldedCount++
            }

            // Advance cursor past the last candle's close time to avoid duplicates.
            // Binance closeTime is inclusive (last ms of the candle), so +1 skips to next candle.
            cursor = klines.last().closeTime + 1

            logger.debug {
                "Fetched page $pageCount for $symbol:$interval — " +
                        "$yieldedCount klines, cursor advanced to $cursor"
            }
        }

        logger.info { "Completed fetching $symbol:$interval — $pageCount pages" }
    }

    /**
     * Fetches a single page of klines from the Binance REST API.
     */
    private suspend fun fetchPage(
        symbol: String,
        interval: String,
        startTime: Long,
        endTime: Long,
        limit: Int,
    ): List<KlineRestResponse> {
        val url = "${config.restBaseUrl}${config.klinesPath}".toHttpUrl().newBuilder()
            .addQueryParameter("symbol", symbol)
            .addQueryParameter("interval", interval)
            .addQueryParameter("startTime", startTime.toString())
            .addQueryParameter("endTime", endTime.toString())
            .addQueryParameter("limit", limit.toString())
            .build()

        val body = fetchBody(Request.Builder().url(url).get().build(), "$symbol:$interval")

        val arrays: List<List<Any>> = objectMapper.readValue(
            body,
            objectMapper.typeFactory.constructCollectionType(
                List::class.java,
                objectMapper.typeFactory.constructCollectionType(List::class.java, Any::class.java)
            )
        )

        return arrays.map { KlineRestResponse.fromJsonArray(it) }
    }

    /**
     * Executes a request and returns the response body, retrying transient failures.
     */
    private suspend fun fetchBody(request: Request, series: String): String {
        var attempt = 1
        var backoffMs = config.retryDelayMs

        while (true) {
            pace()
            val failure = try {
                httpClient.newCall(request).execute().use { response ->
                    if (response.isSuccessful) {
                        return response.body?.string()
                            ?: throw BinanceRestException("Binance REST API returned empty body for $series")
                    }
                    statusFailure(response, series)
                }
            } catch (e: IOException) {
                BinanceRestException("Binance REST request failed for $series: $e", retryable = true, cause = e)
            }

            // A wait above the cap is not sat out here; the caller gets it with the failure
            if (!failure.retryable || (failure.retryAfterMs ?: 0) > config.maxRetryAfterMs) throw failure
            if (attempt >= config.maxAttempts) {
                throw BinanceRestException(
                    "Giving up after $attempt attempts — ${failure.message}",
                    retryable = true,
                    rateLimited = failure.rateLimited,
                    retryAfterMs = failure.retryAfterMs,
                    cause = failure,
                )
            }

            val waitMs = maxOf(backoffMs, failure.retryAfterMs ?: 0)
            logger.warn { "${failure.message} — attempt $attempt of ${config.maxAttempts}, retrying in ${waitMs}ms" }
            sleep(waitMs)

            attempt++
            backoffMs = (backoffMs * 2).coerceAtMost(MAX_RETRY_DELAY_MS)
        }
    }

    /** Keeps [WarmupConfig.requestDelayMs] between any two requests, whatever their outcome. */
    private suspend fun pace() = pacing.withLock {
        if (hasRequested && config.requestDelayMs > 0) sleep(config.requestDelayMs)
        hasRequested = true
    }

    private fun statusFailure(response: Response, series: String): BinanceRestException {
        val code = response.code
        // Compared in seconds, so that an absurd value cannot overflow when converted
        val retryAfterSeconds = response.header("Retry-After")?.toLongOrNull()
        val tooLong = retryAfterSeconds != null && retryAfterSeconds > config.maxRetryAfterMs / 1000
        val retryAfterMs = retryAfterSeconds?.coerceIn(0, MAX_RETRY_AFTER_SECONDS)?.times(1000)
        val detail = "$code for $series: ${response.body?.string() ?: "no body"}"
        var message = if (code == 418) {
            "IP banned by Binance (HTTP $detail). Do not restart before the ban ends" +
                    (retryAfterSeconds?.let { " in ${it}s" } ?: "")
        } else {
            "Binance REST API returned $detail"
        }
        if (tooLong) {
            message += " — Retry-After of ${retryAfterSeconds}s is longer than " +
                    "warmup.max-retry-after-ms (${config.maxRetryAfterMs})"
        }
        return BinanceRestException(
            message,
            retryable = code == 429 || code >= 500,
            rateLimited = code == 429 || code == 418,
            retryAfterMs = retryAfterMs,
        )
    }

    private companion object {
        const val MAX_RETRY_DELAY_MS = 30_000L

        /** Keeps a wait in milliseconds, added to the current time, within a Long. */
        const val MAX_RETRY_AFTER_SECONDS = Long.MAX_VALUE / 2000
    }
}
