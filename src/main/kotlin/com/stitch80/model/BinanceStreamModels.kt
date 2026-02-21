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
 * Maps to Binance's raw trade event JSON.
 * Docs: https://binance-docs.github.io/apidocs/spot/en/#trade-streams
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
 * Maps to Binance's kline/candlestick event JSON.
 * Docs: https://binance-docs.github.io/apidocs/spot/en/#kline-candlestick-streams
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
