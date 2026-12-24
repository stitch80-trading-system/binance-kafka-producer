package com.stitch80

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test

class MarketTest {

    private fun urls(overrides: String) = appConfig(overrides).let { config ->
        listOf(
            config.binance.copy(symbols = listOf("btcusdt"), klineIntervals = listOf("1h"), tradeEnabled = true)
                .buildWebSocketUrl(),
            config.warmup.restBaseUrl + config.warmup.klinesPath,
        )
    }

    @Test
    fun `default endpoints are USDT-M futures`() {
        assertEquals(
            listOf(
                "wss://fstream.binance.com/market/stream?streams=btcusdt@aggTrade/btcusdt@kline_1h",
                "https://fapi.binance.com/fapi/v1/klines",
            ),
            urls(""),
        )
    }

    @Test
    fun `spot market derives the spot endpoints`() {
        assertEquals(
            listOf(
                "wss://stream.binance.com:9443/stream?streams=btcusdt@trade/btcusdt@kline_1h",
                "https://api.binance.com/api/v3/klines",
            ),
            urls("app.binance.market = spot"),
        )
    }

    @Test
    fun `explicit URL overrides win over the market`() {
        val overrides = """
            app.binance.base-url = "ws://localhost:1/stream"
            app.warmup.rest-base-url = "http://localhost:2"
            app.warmup.klines-path = "/klines"
        """

        assertEquals(
            listOf("ws://localhost:1/stream?streams=btcusdt@aggTrade/btcusdt@kline_1h", "http://localhost:2/klines"),
            urls(overrides),
        )
    }

    @Test
    fun `unknown market is rejected`() {
        assertThrows(IllegalArgumentException::class.java) { appConfig("app.binance.market = coinm") }
    }

    private fun handle(message: String): FakeKafka {
        val config = appConfig()
        val kafka = FakeKafka(config)
        val client = kafka.client(config)
        client.start()
        client.handleMessage(message)
        return kafka
    }

    @Test
    fun `futures kline payload is published`() {
        val record = handle(klineMessage(1638747660000, 1638747719999, closed = true)).records.single()

        assertEquals("raw.binance.klines.btcusdt.1m", record.topic())
        assertEquals(1638747660000, record.value().get("openTime"))
        assertEquals("0.0020", record.value().get("close").toString())
        assertEquals("0.500", record.value().get("takerBuyQuoteVolume").toString())
        assertEquals(100L, record.value().get("numberOfTrades"))
    }

    @Test
    fun `spot trade payload is published with its order ids`() {
        val message = """{"stream":"btcusdt@trade","data":{"e":"trade","E":1672515782136,"s":"BTCUSDT",""" +
            """"t":12345,"p":"42000.10","q":"0.001","b":88,"a":50,"T":1672515782135,"m":true,"M":true}}"""

        val record = handle(message).records.single()

        assertEquals("raw.binance.trades.btcusdt", record.topic())
        assertEquals(12345L, record.value().get("tradeId"))
        assertEquals(88L, record.value().get("buyerOrderId"))
        assertEquals(50L, record.value().get("sellerOrderId"))
        assertEquals(1672515782135L, record.value().get("tradeTime"))
    }

    @Test
    fun `futures aggregate trade payload is published as a trade without order ids`() {
        val message = """{"stream":"btcusdt@aggTrade","data":{"e":"aggTrade","E":123456789,"s":"BTCUSDT",""" +
            """"a":5933014,"p":"0.001","q":"100","nq":"100","f":100,"l":105,"T":123456785,"m":true}}"""

        val record = handle(message).records.single()

        assertEquals("raw.binance.trades.btcusdt", record.topic())
        assertEquals(5933014L, record.value().get("tradeId"))
        assertEquals("100", record.value().get("quantity").toString())
        assertEquals(123456785L, record.value().get("tradeTime"))
        assertEquals(-1L, record.value().get("buyerOrderId"))
        assertEquals(-1L, record.value().get("sellerOrderId"))
    }
}
