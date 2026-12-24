package com.stitch80.model

import com.fasterxml.jackson.annotation.JsonIgnoreProperties
import com.fasterxml.jackson.annotation.JsonProperty

/**
 * Binance combined stream wrapper for trade events.
 * Combined streams send messages in the format: { "stream": "btcusdt@trade", "data": { ... } }
 */
@JsonIgnoreProperties(ignoreUnknown = true)
data class BinanceTradeStreamMessage(
    val stream: String,
    val data: BinanceTradeEvent,
)

/** Combined stream wrapper for USDT-M futures aggregate trade events. */
@JsonIgnoreProperties(ignoreUnknown = true)
data class BinanceAggTradeStreamMessage(
    val stream: String,
    val data: BinanceAggTradeEvent,
)

/**
 * Binance combined stream wrapper for kline events.
 * Combined streams send messages in the format: { "stream": "btcusdt@kline_1m", "data": { ... } }
 */
@JsonIgnoreProperties(ignoreUnknown = true)
data class BinanceKlineStreamMessage(
    val stream: String,
    val data: BinanceKlineEvent,
)

/**
 * Maps to Binance's spot raw trade event JSON.
 * Docs: https://developers.binance.com/docs/binance-spot-api-docs/web-socket-streams
 *
 * Example payload:
 * {
 *   "e": "trade",
 *   "E": 1672515782136,
 *   "s": "BTCUSDT",
 *   "t": 12345,
 *   "p": "42000.10",
 *   "q": "0.001",
 *   "b": 88,
 *   "a": 50,
 *   "T": 1672515782136,
 *   "m": true,
 *   "M": true
 * }
 */
@JsonIgnoreProperties(ignoreUnknown = true)
data class BinanceTradeEvent(
    @JsonProperty("e") val eventType: String,    // "trade"
    @JsonProperty("E") val eventTime: Long,      // Event time (ms)
    @JsonProperty("s") val symbol: String,        // "BTCUSDT"
    @JsonProperty("t") val tradeId: Long,         // Trade ID
    @JsonProperty("p") val price: String,         // Price
    @JsonProperty("q") val quantity: String,       // Quantity
    @JsonProperty("b") val buyerOrderId: Long,    // Buyer order ID
    @JsonProperty("a") val sellerOrderId: Long,   // Seller order ID (field is "a" in Binance JSON)
    @JsonProperty("T") val tradeTime: Long,       // Trade time (ms)
    @JsonProperty("m") val isBuyerMaker: Boolean, // Is buyer the maker?
)

/**
 * USDT-M futures aggregate trade: fills with the same price and taking side, aggregated
 * every 100 ms.
 * Docs: https://developers.binance.com/docs/derivatives/usds-margined-futures/websocket-market-streams/Aggregate-Trade-Streams
 *
 * Example payload:
 * { "e": "aggTrade", "E": 123456789, "s": "BTCUSDT", "a": 5933014, "p": "0.001",
 *   "q": "100", "nq": "100", "f": 100, "l": 105, "T": 123456785, "m": true }
 */
@JsonIgnoreProperties(ignoreUnknown = true)
data class BinanceAggTradeEvent(
    @JsonProperty("e") val eventType: String,    // "aggTrade"
    @JsonProperty("E") val eventTime: Long,      // Event time (ms)
    @JsonProperty("s") val symbol: String,        // "BTCUSDT"
    @JsonProperty("a") val aggregateTradeId: Long,
    @JsonProperty("p") val price: String,
    @JsonProperty("q") val quantity: String,
    @JsonProperty("T") val tradeTime: Long,       // Trade time (ms)
    @JsonProperty("m") val isBuyerMaker: Boolean,
) {
    /** An aggregate trade carries no order IDs, so both are reported as [UNKNOWN_ORDER_ID]. */
    fun toTradeEvent() = BinanceTradeEvent(
        eventType = eventType,
        eventTime = eventTime,
        symbol = symbol,
        tradeId = aggregateTradeId,
        price = price,
        quantity = quantity,
        buyerOrderId = UNKNOWN_ORDER_ID,
        sellerOrderId = UNKNOWN_ORDER_ID,
        tradeTime = tradeTime,
        isBuyerMaker = isBuyerMaker,
    )

    companion object {
        const val UNKNOWN_ORDER_ID = -1L
    }
}

/**
 * Maps to Binance's kline/candlestick event JSON.
 * Spot and USDT-M futures use the same field names.
 * Docs: https://developers.binance.com/docs/derivatives/usds-margined-futures/websocket-market-streams/Kline-Candlestick-Streams
 *
 * Example payload:
 * {
 *   "e": "kline",
 *   "E": 1672515782136,
 *   "s": "BTCUSDT",
 *   "k": {
 *     "t": 1672515780000,
 *     "T": 1672515839999,
 *     "s": "BTCUSDT",
 *     "i": "1m",
 *     "o": "42000.00",
 *     "c": "42100.00",
 *     "h": "42150.00",
 *     "l": "41950.00",
 *     "v": "10.5",
 *     "n": 150,
 *     "x": false,
 *     "q": "441750.00",
 *     "V": "6.3",
 *     "Q": "265230.00"
 *   }
 * }
 */
@JsonIgnoreProperties(ignoreUnknown = true)
data class BinanceKlineEvent(
    @JsonProperty("e") val eventType: String,   // "kline"
    @JsonProperty("E") val eventTime: Long,     // Event time (ms)
    @JsonProperty("s") val symbol: String,      // "BTCUSDT"
    @JsonProperty("k") val kline: BinanceKline,
)

@JsonIgnoreProperties(ignoreUnknown = true)
data class BinanceKline(
    @JsonProperty("t") val openTime: Long,       // Kline start time (ms)
    @JsonProperty("T") val closeTime: Long,      // Kline close time (ms)
    @JsonProperty("s") val symbol: String,       // "BTCUSDT"
    @JsonProperty("i") val interval: String,     // "1m"
    @JsonProperty("o") val open: String,         // Open price
    @JsonProperty("c") val close: String,        // Close price
    @JsonProperty("h") val high: String,         // High price
    @JsonProperty("l") val low: String,          // Low price
    @JsonProperty("v") val baseVolume: String,   // Base asset volume
    @JsonProperty("n") val numberOfTrades: Long, // Number of trades
    @JsonProperty("x") val isClosed: Boolean,   // Is this kline closed?
    @JsonProperty("q") val quoteVolume: String,  // Quote asset volume
    @JsonProperty("V") val takerBuyBaseVolume: String,  // Taker buy base asset volume
    @JsonProperty("Q") val takerBuyQuoteVolume: String, // Taker buy quote asset volume
)
