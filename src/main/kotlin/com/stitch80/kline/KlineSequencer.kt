package com.stitch80.kline

import com.stitch80.config.KafkaConfig
import com.stitch80.kafka.KafkaAvroProducer
import mu.KotlinLogging
import org.apache.avro.generic.GenericRecord
import org.apache.kafka.common.header.Headers

private val logger = KotlinLogging.logger {}

/**
 * The single path for klines into Kafka, shared by warmup, gap backfill and the stream.
 *
 * Downstream indicators keep running state, so for each symbol and interval a candle is
 * published only if it opened after the last closed candle already published: within a run of
 * the process each closed candle is published once and in order. The processing core
 * additionally drops stale records. While a series is waiting for a gap backfill, closed stream
 * candles are held back so that they cannot overtake the candles still being fetched over REST.
 */
class KlineSequencer(
    private val kafkaConfig: KafkaConfig,
    private val kafkaProducer: KafkaAvroProducer,
) {
    private class Held(val openTime: Long, val record: GenericRecord)

    private class Series(val topic: String) {
        /** Candles opening at or before this time are already covered. Null until known. */
        var publishedUpTo: Long? = null
        /** Open time of the candle that should close next. Null until known. */
        var nextOpenTime: Long? = null
        var awaitingBackfill = false
        /** The latest forming candle that has already asked for a backfill. */
        var gapAskedAt = Long.MIN_VALUE
        val held = mutableListOf<Held>()
    }

    private val seriesByTopic = mutableMapOf<String, Series>()
    private var generation = 0L

    private fun series(symbol: String, interval: String): Series {
        val topic = kafkaConfig.klineTopic(symbol, interval)
        return seriesByTopic.getOrPut(topic) { Series(topic) }
    }

    /** Publishes a closed candle from REST. Returns false if it was already covered. */
    @Synchronized
    fun publishClosed(
        symbol: String,
        interval: String,
        openTime: Long,
        record: GenericRecord,
        headers: Headers? = null,
    ): Boolean = publish(series(symbol, interval), symbol, openTime, record, closed = true, headers)

    /**
     * Publishes a candle received from the stream, or holds it until the backfill is done.
     *
     * A closed candle that skips over the next expected one means candles are missing. It is
     * then held and the series with it; the returned generation asks the caller to backfill
     * the series and [resume] it. Returns null otherwise.
     */
    @Synchronized
    fun publishFromStream(
        symbol: String,
        interval: String,
        openTime: Long,
        closed: Boolean,
        record: GenericRecord,
    ): Long? {
        if (!closed) observeForming(symbol, interval, openTime)?.let { return it }
        val series = series(symbol, interval)
        if (series.awaitingBackfill) {
            // Unfinished updates are dropped: a newer one follows within a second
            if (closed) series.held.add(Held(openTime, record))
            return null
        }
        val nextOpenTime = series.nextOpenTime
        if (closed && nextOpenTime != null && openTime > nextOpenTime) {
            logger.warn { "Candles from $nextOpenTime to $openTime are missing in ${series.topic}" }
            series.awaitingBackfill = true
            series.held.add(Held(openTime, record))
            return generation
        }
        publish(series, symbol, openTime, record, closed, headers = null)
        return null
    }

    /**
     * Notes the candle that is still forming. For a series with nothing published yet (warmup
     * disabled) this marks where a backfill has to start if the connection drops before it closes.
     *
     * A forming candle later than the next expected one means a closed candle was lost; waiting
     * for the next close would delay it by a whole interval. The series is then held and the
     * returned generation asks for a backfill, once per forming candle so that a gap REST cannot
     * fill is not requested on every update. Returns null otherwise.
     */
    @Synchronized
    fun observeForming(symbol: String, interval: String, openTime: Long): Long? {
        val series = series(symbol, interval)
        val nextOpenTime = series.nextOpenTime
        if (series.publishedUpTo == null) {
            series.publishedUpTo = openTime - 1
            series.nextOpenTime = openTime
        } else if (nextOpenTime != null && openTime > nextOpenTime &&
            openTime > series.gapAskedAt && !series.awaitingBackfill
        ) {
            logger.warn { "Candles from $nextOpenTime to $openTime are missing in ${series.topic}" }
            series.gapAskedAt = openTime
            series.awaitingBackfill = true
            return generation
        }
        return null
    }

    @Synchronized
    fun publishedUpTo(symbol: String, interval: String): Long? = series(symbol, interval).publishedUpTo

    /**
     * Starts holding back the given series. The returned generation is needed to [resume] them,
     * so that a backfill belonging to an earlier connection cannot release them.
     */
    @Synchronized
    fun holdForBackfill(series: List<Pair<String, String>>): Long {
        series.forEach { (symbol, interval) -> series(symbol, interval).awaitingBackfill = true }
        return ++generation
    }

    /** Publishes what was held back for a series and lets the stream through again. */
    @Synchronized
    fun resume(symbol: String, interval: String, generation: Long) {
        if (generation != this.generation) return
        val series = series(symbol, interval)
        val held = series.held.sortedBy { it.openTime }
        val expected = series.nextOpenTime
        val first = held.firstOrNull { expected != null && it.openTime >= expected }
        if (first != null && first.openTime != expected) {
            logger.warn {
                "REST omitted candles in ${series.topic}: open times from $expected " +
                        "up to ${first.openTime} are missing"
            }
        }
        held.forEach {
            publish(series, symbol.uppercase(), it.openTime, it.record, closed = true, headers = null)
        }
        series.held.clear()
        series.awaitingBackfill = false
    }

    private fun publish(
        series: Series,
        symbol: String,
        openTime: Long,
        record: GenericRecord,
        closed: Boolean,
        headers: Headers?,
    ): Boolean {
        val upTo = series.publishedUpTo
        if (upTo != null && openTime <= upTo) {
            logger.debug { "Dropping already published candle $openTime for ${series.topic}" }
            return false
        }
        kafkaProducer.send(series.topic, symbol.uppercase(), record, headers)
        if (closed) {
            series.publishedUpTo = openTime
            series.nextOpenTime = record.get("closeTime") as Long + 1
        }
        return true
    }
}
