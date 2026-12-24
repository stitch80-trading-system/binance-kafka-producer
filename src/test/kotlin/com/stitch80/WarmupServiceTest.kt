package com.stitch80

import com.stitch80.metrics.AppMetrics
import com.stitch80.serialization.KlineAvroMapper
import com.stitch80.warmup.WarmupService
import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import java.time.Clock
import java.time.Instant
import java.time.ZoneOffset

class WarmupServiceTest {

    private val server = MockWebServer()
    private val now = 1_000_000L
    private val clock = Clock.fixed(Instant.ofEpochMilli(now), ZoneOffset.UTC)

    @AfterEach
    fun tearDown() = server.shutdown()

    @Test
    fun `only candles that closed before now are published`() {
        server.enqueue(
            MockResponse().setBody(
                "[${klineRow(880_000, 939_999)},${klineRow(940_000, now)},${klineRow(1_000_000, 1_059_999)}]"
            )
        )
        server.enqueue(MockResponse().setBody("[]"))
        val config = appConfig(
            """app.warmup { rest-base-url = "${server.url("/").toString().trimEnd('/')}"
                 start-offset = "1970-01-01T00:00:00Z", request-delay-ms = 0 }"""
        )
        val kafka = FakeKafka(config)

        WarmupService(
            config.warmup, config.kafka, kafka.producer, kafka.sequencer, KlineAvroMapper(), AppMetrics(), clock
        )
            .execute(listOf("btcusdt"), listOf("1m"))

        assertEquals(listOf(880_000L), kafka.openTimes("raw.binance.klines.btcusdt.1m"))
    }
}
