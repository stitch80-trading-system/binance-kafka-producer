package com.example.producer.model

import com.fasterxml.jackson.annotation.JsonIgnoreProperties
import com.fasterxml.jackson.annotation.JsonProperty

/**
 * Binance combined stream wrapper.
 * Combined streams send messages in the format: { "stream": "btcusdt@trade", "data": { ... } }
 */
@JsonIgnoreProperties(ignoreUnknown = true)
data class BinanceStreamMessage(
    val stream: String,
    val data: BinanceTradeEvent,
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
