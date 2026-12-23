package com.stitch80

import ch.qos.logback.classic.Level
import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import com.stitch80.config.AppConfig
import com.stitch80.kline.KlineBackfill
import com.stitch80.metrics.AppMetrics
import com.stitch80.serialization.KlineAvroMapper
import com.stitch80.warmup.BinanceRestClient
import com.stitch80.warmup.WarmupService
import com.stitch80.websocket.BinanceWebSocketClient
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.runBlocking
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import okhttp3.mockwebserver.Dispatcher
import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import okhttp3.mockwebserver.RecordedRequest
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.slf4j.LoggerFactory
import java.time.Clock
import java.time.Instant
import java.time.ZoneOffset
import java.util.concurrent.atomic.AtomicInteger

private const val TOPIC = "raw.binance.klines.btcusdt.1m"

@Timeout(20)
class StreamContinuityTest {

    private val server = MockWebServer()
    private var client: BinanceWebSocketClient? = null

    @AfterEach
    fun tearDown() {
        client?.close()
        server.shutdown()
    }

    private fun candle(minute: Long, closed: Boolean = true) =
        klineMessage(minute * 60_000, minute * 60_000 + 59_999, closed)

    private fun testConfig(overrides: String = ""): AppConfig {
        val base = server.url("/").toString().trimEnd('/')
        return appConfig(
            """
            app.binance { base-url = "$base/stream", symbols = [btcusdt], kline-intervals = [1m]
                          reconnect-delay-ms = 1, max-reconnect-delay-ms = 1 }
            app.warmup { rest-base-url = "$base", request-delay-ms = 0, close-margin-ms = 0 }
            $overrides
            """
        )
    }

    private fun client(config: AppConfig, kafka: FakeKafka, nanoTime: () -> Long = System::nanoTime) =
        kafka.client(config, nanoTime).also { client = it }

    private fun waitFor(condition: () -> Boolean) {
        val deadline = System.nanoTime() + 5_000_000_000
        while (!condition() && System.nanoTime() < deadline) Thread.sleep(10)
    }

    @Test
    fun `a closed candle is published once and never behind a later one`() {
        val config = testConfig()
        val kafka = FakeKafka(config)
        val client = client(config, kafka)
        client.start()

        listOf(1L, 1L, 2L, 1L).forEach { client.handleMessage(candle(it)) }

        assertEquals(listOf(60_000L, 120_000L), kafka.openTimes(TOPIC))
    }

    private fun rows(vararg minutes: Long) =
        MockResponse().setBody(minutes.joinToString(",", "[", "]") { klineRow(it * 60_000, it * 60_000 + 59_999) })

    private fun backfill(config: AppConfig, kafka: FakeKafka, sleep: suspend (Long) -> Unit = {}) = KlineBackfill(
        config.binance, BinanceRestClient(config.warmup), kafka.sequencer, KlineAvroMapper(),
        Clock.fixed(Instant.ofEpochMilli(3_630_000), ZoneOffset.UTC), sleep,
    )

    @Test
    fun `the stream does not repeat a candle that warmup published`() {
        server.enqueue(rows(1))
        server.enqueue(rows())
        val config = testConfig("""app.warmup.start-offset = "1970-01-01T00:00:00Z" """)
        val kafka = FakeKafka(config)

        WarmupService(
            config.warmup, config.kafka, kafka.producer, kafka.sequencer, KlineAvroMapper(), AppMetrics()
        ).execute(listOf("btcusdt"), listOf("1m"))
        val client = client(config, kafka)
        client.start()
        client.handleMessage(candle(1))
        client.handleMessage(candle(2))

        assertEquals(listOf(60_000L, 120_000L), kafka.openTimes(TOPIC))
    }

    @Test
    fun `a failed backfill is retried and stream candles wait behind it`() {
        val config = testConfig(
            "app.binance { reconnect-delay-ms = 10, max-reconnect-delay-ms = 30 }"
        )
        val kafka = FakeKafka(config)
        val client = client(config, kafka)
        client.start()
        client.handleMessage(candle(1))
        repeat(3) { server.enqueue(MockResponse().setResponseCode(400)) }
        server.enqueue(rows(2))
        server.enqueue(rows())
        val delays = mutableListOf<Long>()
        val backfill = backfill(config, kafka) {
            delays.add(it)
            client.handleMessage(candle(3))     // arrives while the gap is still open
            assertEquals(listOf(60_000L), kafka.openTimes(TOPIC))
        }

        runBlocking { backfill.run(backfill.hold()) }

        assertEquals(listOf(60_000L, 120_000L, 180_000L), kafka.openTimes(TOPIC))
        assertEquals(listOf(10L, 20L, 30L), delays)
    }

    @Test
    fun `a rate limited backfill waits as long as Binance asked before the next series`() {
        val config = testConfig("app.binance.kline-intervals = [1m, 5m]\n app.warmup.max-attempts = 1")
        val kafka = FakeKafka(config)
        kafka.sequencer.observeForming("btcusdt", "1m", 60_000)
        kafka.sequencer.observeForming("btcusdt", "5m", 300_000)
        server.enqueue(MockResponse().setResponseCode(429).addHeader("Retry-After", "7"))
        repeat(2) { server.enqueue(rows()) }
        val requestsBeforeWait = mutableListOf<Int>()
        val delays = mutableListOf<Long>()
        val backfill = backfill(config, kafka) {
            requestsBeforeWait.add(server.requestCount)
            delays.add(it)
        }

        runBlocking { backfill.run(backfill.hold()) }

        assertEquals(listOf(1), requestsBeforeWait)
        assertEquals(listOf(7000L), delays)
    }

    @Test
    fun `a candle forming at disconnect is backfilled even when nothing was published yet`() {
        server.enqueue(rows(1))
        server.enqueue(rows())
        val config = testConfig()
        val kafka = FakeKafka(config)
        val client = client(config, kafka)
        client.start()
        client.handleMessage(candle(1, closed = false))
        val backfill = backfill(config, kafka)

        runBlocking { backfill.run(backfill.hold()) }

        assertEquals(listOf(60_000L), kafka.openTimes(TOPIC))
    }

    private fun serveMinutes(vararg minutes: Long) {
        server.dispatcher = object : Dispatcher() {
            override fun dispatch(request: RecordedRequest): MockResponse {
                val startTime = request.requestUrl!!.queryParameter("startTime")!!.toLong()
                return rows(*minutes.filter { it * 60_000 >= startTime }.toLongArray())
            }
        }
    }

    @Test
    fun `backfilled records are closed and not marked as warmup`() {
        serveMinutes(2, 3)
        val config = testConfig()
        val kafka = FakeKafka(config)
        kafka.sequencer.observeForming("btcusdt", "1m", 120_000)
        val backfill = backfill(config, kafka)

        runBlocking { backfill.run(backfill.hold()) }

        assertEquals(listOf(120_000L, 180_000L), kafka.openTimes(TOPIC))
        kafka.records.forEach {
            assertEquals(true, it.value().get("isClosed"))
            assertNull(it.headers().lastHeader("X-Warmup"))
        }
    }

    @Test
    fun `a backfill of an earlier connection cannot release a series`() {
        val config = testConfig()
        val kafka = FakeKafka(config)
        val client = client(config, kafka)
        client.start()
        val series = listOf("btcusdt" to "1m")
        val first = kafka.sequencer.holdForBackfill(series)
        val second = kafka.sequencer.holdForBackfill(series)
        client.handleMessage(candle(1))

        kafka.sequencer.resume("btcusdt", "1m", first)
        assertEquals(emptyList<Long>(), kafka.openTimes(TOPIC))

        kafka.sequencer.resume("btcusdt", "1m", second)
        assertEquals(listOf(60_000L), kafka.openTimes(TOPIC))
    }

    @Test
    fun `a gap in the stream is backfilled before the later candle`() {
        serveMinutes(2, 3)
        val config = testConfig()
        val kafka = FakeKafka(config)
        val client = client(config, kafka)
        client.start()

        client.handleMessage(candle(1))
        client.handleMessage(candle(3))
        waitFor { kafka.openTimes(TOPIC).size >= 3 }

        assertEquals(listOf(60_000L, 120_000L, 180_000L), kafka.openTimes(TOPIC))
    }

    private fun boundaryBackfill(now: Long): Pair<List<Long>, List<Long>> {
        serveMinutes(1)
        val config = testConfig("app.warmup.close-margin-ms = 2000")
        val kafka = FakeKafka(config)
        kafka.sequencer.observeForming("btcusdt", "1m", 60_000)
        val clock = TestClock(now)
        val delays = mutableListOf<Long>()
        val backfill = KlineBackfill(
            config.binance, BinanceRestClient(config.warmup), kafka.sequencer, KlineAvroMapper(), clock
        ) {
            delays.add(it)
            clock.now += it
        }

        runBlocking { backfill.run(backfill.hold()) }

        return delays to kafka.openTimes(TOPIC)
    }

    @Test
    fun `a backfill just after a candle boundary waits out the margin`() {
        assertEquals(listOf(1500L) to listOf(60_000L), boundaryBackfill(now = 120_500))
    }

    @Test
    fun `a backfill just before a candle boundary waits until the margin after it`() {
        assertEquals(listOf(3000L) to listOf(60_000L), boundaryBackfill(now = 119_000))
    }

    @Test
    fun `the reconnect delay is reset only by a connection that stayed up`() {
        val config = appConfig("app.binance { reconnect-delay-ms = 1000, stable-connection-ms = 60000 }")
        var nanos = -5_000_000_000L     // the origin of System.nanoTime is arbitrary
        val client = client(config, FakeKafka(config)) { nanos }
        fun connectionLasting(millis: Long): Long {
            client.connectionOpened()
            nanos += millis * 1_000_000
            return client.takeReconnectDelay()
        }

        val delays = listOf(10L, 10L, 59_999L, 60_000L, 10L).map(::connectionLasting)

        assertEquals(listOf(1000L, 2000L, 4000L, 1000L, 2000L), delays)
    }

    @Test
    fun `a forming candle that skips ahead triggers the backfill at once`() {
        serveMinutes(2)
        val config = testConfig()
        val kafka = FakeKafka(config)
        val client = client(config, kafka)
        client.start()

        client.handleMessage(candle(1))
        client.handleMessage(candle(3, closed = false))
        waitFor { kafka.openTimes(TOPIC).size >= 2 }

        assertEquals(listOf(60_000L, 120_000L), kafka.openTimes(TOPIC))
    }

    @Test
    fun `a gap that REST cannot fill is asked for once per forming candle`() {
        serveMinutes()
        val config = testConfig()
        val kafka = FakeKafka(config)
        val client = client(config, kafka)
        client.start()
        client.handleMessage(candle(1))

        client.handleMessage(candle(3, closed = false))
        waitFor { server.requestCount >= 1 }
        repeat(5) {
            Thread.sleep(20)
            client.handleMessage(candle(3, closed = false))
        }
        Thread.sleep(100)

        assertEquals(1, server.requestCount)
    }

    @Test
    fun `a candle missing between published and held ones is reported`() {
        val config = testConfig()
        val kafka = FakeKafka(config)
        val client = client(config, kafka)
        client.start()
        val log = ListAppender<ILoggingEvent>().apply { start() }
        val logger = LoggerFactory.getLogger("com.stitch80.kline") as Logger
        logger.addAppender(log)

        client.handleMessage(candle(1))
        val generation = kafka.sequencer.holdForBackfill(listOf("btcusdt" to "1m"))
        client.handleMessage(candle(3))
        kafka.sequencer.resume("btcusdt", "1m", generation)
        logger.detachAppender(log)

        val warning = log.list.single { it.level == Level.WARN }.formattedMessage
        assertTrue(TOPIC in warning && "120000" in warning, warning)
        assertEquals(listOf(60_000L, 180_000L), kafka.openTimes(TOPIC))
    }

    private fun banned(clock: TestClock, config: AppConfig, kafka: FakeKafka, sleep: (Long) -> Unit) = KlineBackfill(
        config.binance, BinanceRestClient(config.warmup), kafka.sequencer, KlineAvroMapper(), clock
    ) {
        sleep(it)
        clock.now += it
    }

    @Test
    fun `a backfill waits out a Retry-After above the cap before asking again`() {
        val config = testConfig()
        val kafka = FakeKafka(config)
        kafka.sequencer.observeForming("btcusdt", "1m", 60_000)
        server.enqueue(MockResponse().setResponseCode(429).addHeader("Retry-After", "100000"))
        server.enqueue(rows())
        val waits = mutableListOf<Pair<Int, Long>>()
        val backfill = banned(TestClock(3_630_000), config, kafka) { waits.add(server.requestCount to it) }

        runBlocking { backfill.run(backfill.hold()) }

        assertEquals(listOf(1 to 100_000_000L), waits)
        assertEquals(2, server.requestCount)
    }

    @Test
    fun `a reconnect does not cut a Retry-After wait short`() {
        val config = testConfig()
        val kafka = FakeKafka(config)
        kafka.sequencer.observeForming("btcusdt", "1m", 60_000)
        server.enqueue(MockResponse().setResponseCode(429).addHeader("Retry-After", "600"))
        server.enqueue(rows())
        val clock = TestClock(3_630_000)
        val waits = mutableListOf<Pair<Int, Long>>()
        var reconnect = true
        val backfill = banned(clock, config, kafka) {
            if (reconnect) throw CancellationException("reconnect")
            waits.add(server.requestCount to it)
        }
        assertThrows(CancellationException::class.java) { runBlocking { backfill.run(backfill.hold()) } }
        reconnect = false
        clock.now += 100_000

        runBlocking { backfill.run(backfill.hold()) }

        assertEquals(listOf(1 to 500_000L), waits)
    }

    @Test
    fun `candles that closed while disconnected are fetched before the stream continues`() {
        val connections = AtomicInteger()
        server.dispatcher = object : Dispatcher() {
            override fun dispatch(request: RecordedRequest): MockResponse {
                val url = request.requestUrl!!
                if (url.encodedPath == "/stream") {
                    val connection = connections.incrementAndGet()
                    return MockResponse().withWebSocketUpgrade(object : WebSocketListener() {
                        override fun onOpen(webSocket: WebSocket, response: okhttp3.Response) {
                            if (connection == 1) {
                                webSocket.send(candle(1))
                                webSocket.close(1000, null)
                            } else {
                                webSocket.send(candle(3))
                            }
                        }

                        override fun onClosing(webSocket: WebSocket, code: Int, reason: String) {
                            webSocket.close(1000, null)
                        }
                    })
                }
                val startTime = url.queryParameter("startTime")!!.toLong()
                val rows = listOf(1L, 2L).map { it * 60_000 }.filter { it >= startTime }
                return MockResponse().setBody(rows.joinToString(",", "[", "]") { klineRow(it, it + 59_999) })
            }
        }
        val config = testConfig()
        val kafka = FakeKafka(config)

        client(config, kafka).connect()
        waitFor { kafka.openTimes(TOPIC).contains(180_000L) }

        assertEquals(listOf(60_000L, 120_000L, 180_000L), kafka.openTimes(TOPIC))
    }
}
