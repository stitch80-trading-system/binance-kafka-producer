package com.stitch80

import com.stitch80.warmup.BinanceRestClient
import com.stitch80.warmup.BinanceRestException
import com.stitch80.warmup.KlineRestResponse
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import okhttp3.mockwebserver.SocketPolicy
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout

@Timeout(20)
class BinanceRestClientTest {

    private val server = MockWebServer()
    private val delays = mutableListOf<Long>()

    @AfterEach
    fun tearDown() = server.shutdown()

    private fun fetch(): List<KlineRestResponse> {
        val config = appConfig(
            """app.warmup { rest-base-url = "${server.url("/").toString().trimEnd('/')}", request-delay-ms = 0, close-margin-ms = 0 }"""
        )
        val client = BinanceRestClient(config.warmup) { delays.add(it) }
        // The range ends with the only candle, so a successful fetch is a single page
        return runBlocking { client.fetchKlines("btcusdt", "1m", 0, 60_000).toList() }
    }

    private fun status(code: Int) = MockResponse().setResponseCode(code)

    private fun page() = MockResponse().setBody("[${klineRow(0, 59_999)}]")

    @Test
    fun `transient failures are retried, waiting at least as long as Retry-After`() {
        server.enqueue(MockResponse().setSocketPolicy(SocketPolicy.DISCONNECT_AFTER_REQUEST))
        server.enqueue(status(500))
        server.enqueue(status(429).addHeader("Retry-After", "7"))
        server.enqueue(page())

        assertEquals(listOf(0L), fetch().map { it.openTime })
        assertEquals(listOf(1000L, 2000L, 7000L), delays.filter { it > 0 })
    }

    @Test
    fun `gives up after five attempts`() {
        repeat(5) { server.enqueue(status(503)) }

        val failure = assertThrows(RuntimeException::class.java) { fetch() }

        assertTrue(failure.message!!.contains("503"), failure.message)
        assertEquals(5, server.requestCount)
        assertEquals(listOf(1000L, 2000L, 4000L, 8000L), delays)
    }

    @Test
    fun `an IP ban fails at once`() {
        server.enqueue(status(418).addHeader("Retry-After", "120"))

        val failure = assertThrows(RuntimeException::class.java) { fetch() }

        assertTrue(failure.message!!.contains("banned"), failure.message)
        assertEquals(1, server.requestCount)
    }

    private fun client(settings: String = "request-delay-ms = 0, close-margin-ms = 0"): BinanceRestClient {
        val config = appConfig(
            """app.warmup { rest-base-url = "${server.url("/").toString().trimEnd('/')}", $settings }"""
        )
        return BinanceRestClient(config.warmup) { delays.add(it) }
    }

    private fun BinanceRestClient.klines(startTime: Long, endTime: Long, symbol: String = "btcusdt") =
        runBlocking { fetchKlines(symbol, "1m", startTime, endTime).toList() }

    @Test
    fun `a candle counts as closed only once the margin has passed`() {
        server.enqueue(
            MockResponse().setBody("[${klineRow(0, 97_999)},${klineRow(98_000, 98_000)},${klineRow(98_001, 99_999)}]")
        )

        val klines = client("request-delay-ms = 0, close-margin-ms = 2000").klines(0, 100_000)

        assertEquals(listOf(0L), klines.map { it.openTime })
    }

    @Test
    fun `the row limit fits the range`() {
        repeat(2) { server.enqueue(MockResponse().setBody("[]")) }
        val client = client()

        client.klines(60_000, 240_000)
        client.klines(0, 600_000_000)

        assertEquals("5", server.takeRequest().requestUrl!!.queryParameter("limit"))
        assertEquals("1000", server.takeRequest().requestUrl!!.queryParameter("limit"))
    }

    @Test
    fun `every request is paced, across series and after a failure`() {
        server.enqueue(status(400))
        repeat(2) { server.enqueue(MockResponse().setBody("[]")) }
        val client = client("request-delay-ms = 150")

        assertThrows(RuntimeException::class.java) { client.klines(0, 60_000) }
        client.klines(0, 60_000, "ethusdt")
        client.klines(0, 60_000, "solusdt")

        assertEquals(listOf(150L, 150L), delays)
    }

    @Test
    fun `a Retry-After above the cap is not waited for`() {
        server.enqueue(status(429).addHeader("Retry-After", "301"))
        server.enqueue(status(429).addHeader("Retry-After", Long.MAX_VALUE.toString()))
        val client = client()

        val waits = List(2) {
            val failure = assertThrows(BinanceRestException::class.java) { client.klines(0, 60_000) }
            assertTrue(failure.message!!.contains("max-retry-after-ms"), failure.message)
            failure.retryAfterMs!!
        }

        // The requested wait is still reported, and an absurd one stays positive
        assertEquals(301_000L, waits[0])
        assertTrue(waits[1] > Long.MAX_VALUE / 4, "${waits[1]}")
        assertEquals(2, server.requestCount)
        assertEquals(emptyList<Long>(), delays)
    }

    @Test
    fun `a client error fails at once`() {
        server.enqueue(status(400).setBody("""{"code":-1121,"msg":"Invalid symbol."}"""))

        val failure = assertThrows(RuntimeException::class.java) { fetch() }

        assertTrue(failure.message!!.contains("Invalid symbol"), failure.message)
        assertEquals(1, server.requestCount)
    }
}
