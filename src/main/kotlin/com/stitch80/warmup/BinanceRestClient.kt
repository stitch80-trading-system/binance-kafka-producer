package com.stitch80.warmup

import com.fasterxml.jackson.databind.ObjectMapper
import com.stitch80.config.WarmupConfig
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import mu.KotlinLogging
import okhttp3.HttpUrl.Companion.toHttpUrl
import okhttp3.OkHttpClient
import okhttp3.Request
import java.util.concurrent.TimeUnit

private val logger = KotlinLogging.logger {}

/**
 * Fetches historical klines from the Binance REST API with automatic pagination.
 *
 * Binance API endpoint: GET /api/v3/klines
 *   - max 1000 records per call (server-side limit)
 *   - paginates by advancing startTime past the last candle's closeTime
 *   - returns klines as JSON arrays (not objects)
 *
 * Docs: https://binance-docs.github.io/apidocs/spot/en/#kline-candlestick-data
 */
class BinanceRestClient(
    private val config: WarmupConfig,
) {
    private val objectMapper = ObjectMapper()
    private val httpClient = OkHttpClient.Builder()
        .connectTimeout(10, TimeUnit.SECONDS)
        .readTimeout(30, TimeUnit.SECONDS)
        .build()

    /**
     * Fetches all closed klines for the given symbol and interval between [startTime] and [endTime].
     *
     * Returns a lazy [Sequence] that paginates automatically. Each page makes one HTTP call
     * with a configurable delay between pages for rate limiting.
     *
     * The currently open candle (closeTime > endTime) is filtered out.
     *
     * @param symbol Trading pair in uppercase, e.g. "BTCUSDT"
     * @param interval Kline interval, e.g. "1h", "5h", "1d"
     * @param startTime Start of the range (inclusive, ms since epoch)
     * @param endTime End of the range (exclusive for open candle filtering, ms since epoch)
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
            val klines = fetchPage(symbol.uppercase(), interval, cursor, endTime)
            if (klines.isEmpty()) break

            pageCount++
            var yieldedCount = 0

            for (kline in klines) {
                // Skip the currently open candle — its data is incomplete
                if (kline.closeTime > endTime) continue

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

            // Rate limiting between paginated calls
            if (cursor < endTime) {
                delay(config.requestDelayMs)
            }
        }

        logger.info { "Completed fetching $symbol:$interval — $pageCount pages" }
    }

    /**
     * Fetches a single page of klines from the Binance REST API.
     */
    private fun fetchPage(
        symbol: String,
        interval: String,
        startTime: Long,
        endTime: Long,
    ): List<KlineRestResponse> {
        val url = "${config.restBaseUrl}${config.klinesPath}".toHttpUrl().newBuilder()
            .addQueryParameter("symbol", symbol)
            .addQueryParameter("interval", interval)
            .addQueryParameter("startTime", startTime.toString())
            .addQueryParameter("endTime", endTime.toString())
            .addQueryParameter("limit", config.batchSize.toString())
            .build()

        val request = Request.Builder().url(url).get().build()

        val response = httpClient.newCall(request).execute()
        response.use { resp ->
            if (!resp.isSuccessful) {
                val body = resp.body?.string() ?: "no body"
                throw RuntimeException(
                    "Binance REST API returned ${resp.code} for $symbol:$interval: $body"
                )
            }

            val body = resp.body?.string()
                ?: throw RuntimeException("Binance REST API returned empty body for $symbol:$interval")

            val arrays: List<List<Any>> = objectMapper.readValue(
                body,
                objectMapper.typeFactory.constructCollectionType(
                    List::class.java,
                    objectMapper.typeFactory.constructCollectionType(List::class.java, Any::class.java)
                )
            )

            return arrays.map { KlineRestResponse.fromJsonArray(it) }
        }
    }
}
