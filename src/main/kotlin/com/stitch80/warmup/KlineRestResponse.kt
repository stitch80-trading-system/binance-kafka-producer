package com.stitch80.warmup

/**
 * Parsed representation of a single kline from the Binance REST API.
 *
 * The REST API returns each kline as a JSON array (not an object):
 *   [openTime, open, high, low, close, volume, closeTime, quoteVolume,
 *    numberOfTrades, takerBuyBaseVolume, takerBuyQuoteVolume, ignore]
 *
 * This data class maps those positional fields to named properties
 * matching the KlineEvent Avro schema used by the WebSocket flow.
 */
data class KlineRestResponse(
    val openTime: Long,
    val open: String,
    val high: String,
    val low: String,
    val close: String,
    val baseVolume: String,
    val closeTime: Long,
    val quoteVolume: String,
    val numberOfTrades: Long,
    val takerBuyBaseVolume: String,
    val takerBuyQuoteVolume: String,
) {
    companion object {
        /**
         * Parses a single kline array from the Binance REST API response.
         * Expected format: [long, string, string, string, string, string, long, string, long, string, string, string]
         */
        fun fromJsonArray(arr: List<Any>): KlineRestResponse {
            return KlineRestResponse(
                openTime = (arr[0] as Number).toLong(),
                open = arr[1].toString(),
                high = arr[2].toString(),
                low = arr[3].toString(),
                close = arr[4].toString(),
                baseVolume = arr[5].toString(),
                closeTime = (arr[6] as Number).toLong(),
                quoteVolume = arr[7].toString(),
                numberOfTrades = (arr[8] as Number).toLong(),
                takerBuyBaseVolume = arr[9].toString(),
                takerBuyQuoteVolume = arr[10].toString(),
            )
        }
    }
}
