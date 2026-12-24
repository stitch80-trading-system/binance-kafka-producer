package com.stitch80

import com.stitch80.kline.KlineInterval
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import java.time.Instant

class KlineIntervalTest {

    @Test
    fun `nearest candle boundary`() {
        val cases = listOf(
            Triple("4h", "2026-12-23T09:59:00Z", "2026-12-23T08:00:00Z"),
            Triple("4h", "2026-12-23T10:01:00Z", "2026-12-23T12:00:00Z"),
            // weeks start on Monday: 2026-12-21 and 2026-12-28
            Triple("1w", "2026-12-23T12:00:00Z", "2026-12-21T00:00:00Z"),
            Triple("1w", "2026-12-25T00:00:00Z", "2026-12-28T00:00:00Z"),
            // February has 28 days, January 31
            Triple("1M", "2027-02-10T00:00:00Z", "2027-02-01T00:00:00Z"),
            Triple("1M", "2027-02-20T00:00:00Z", "2027-03-01T00:00:00Z"),
            Triple("1M", "2027-01-15T00:00:00Z", "2027-01-01T00:00:00Z"),
            Triple("1M", "2027-01-20T00:00:00Z", "2027-02-01T00:00:00Z"),
        )

        val actual = cases.map { (interval, now, _) ->
            val boundary = KlineInterval.nearestBoundary(interval, Instant.parse(now).toEpochMilli())
            Triple(interval, now, Instant.ofEpochMilli(boundary).toString())
        }

        assertEquals(cases, actual)
    }
}
