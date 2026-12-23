package com.stitch80.kline

import java.time.Duration
import java.time.Instant
import java.time.ZoneOffset
import java.time.temporal.ChronoUnit

/** Timing of Binance kline intervals such as "1m", "4h", "1d", "1w" and "1M". All are UTC aligned. */
object KlineInterval {

    private val pattern = Regex("""(\d+)([smhdwM])""")

    /** Binance weeks start on Monday, while the epoch fell on a Thursday. */
    private val weekOffsetMs = Duration.ofDays(4).toMillis()

    private fun parse(interval: String): Pair<Long, String> {
        val match = pattern.matchEntire(interval)
            ?: throw IllegalArgumentException("Unknown kline interval: '$interval'")
        return match.groupValues[1].toLong() to match.groupValues[2]
    }

    /** The length of one candle. Months vary, so the shortest one is assumed. */
    fun shortestMillis(interval: String): Long {
        val (count, unit) = parse(interval)
        val unitLength = when (unit) {
            "s" -> Duration.ofSeconds(1)
            "m" -> Duration.ofMinutes(1)
            "h" -> Duration.ofHours(1)
            "d" -> Duration.ofDays(1)
            "w" -> Duration.ofDays(7)
            else -> Duration.ofDays(28)
        }
        return unitLength.toMillis() * count
    }

    /** The candle open time, past or coming, that is closest to [now]. */
    fun nearestBoundary(interval: String, now: Long): Long {
        if (parse(interval).second == "M") {
            val month = Instant.ofEpochMilli(now).atZone(ZoneOffset.UTC)
                .truncatedTo(ChronoUnit.DAYS).withDayOfMonth(1)
            return listOf(month, month.plusMonths(1))
                .map { it.toInstant().toEpochMilli() }
                .minBy { kotlin.math.abs(it - now) }
        }
        // Days and shorter are taken as aligned to the epoch. For "3d" no official source confirms
        // this; if Binance aligns it otherwise, a backfill misses a wait or makes a needless one of
        // a few seconds, and gap detection repairs a candle missed that way.
        val length = shortestMillis(interval)
        val offset = if (interval.endsWith("w")) weekOffsetMs else 0
        return Math.floorDiv(now - offset + length / 2, length) * length + offset
    }
}
