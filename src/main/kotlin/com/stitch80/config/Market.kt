package com.stitch80.config

/**
 * The Binance market to read. It fixes the endpoints and the trade stream, which differ
 * between spot and USDT-M futures; the kline stream and REST kline rows have the same shape.
 */
enum class Market(
    val configName: String,
    val webSocketBaseUrl: String,
    val restBaseUrl: String,
    val klinesPath: String,
    /** Stream name suffix for trades: futures publishes aggregate trades only. */
    val tradeStream: String,
) {
    USDM_FUTURES(
        "usdm-futures",
        "wss://fstream.binance.com/market/stream",
        "https://fapi.binance.com",
        "/fapi/v1/klines",
        "aggTrade",
    ),
    SPOT(
        "spot",
        "wss://stream.binance.com:9443/stream",
        "https://api.binance.com",
        "/api/v3/klines",
        "trade",
    );

    companion object {
        fun fromConfigName(name: String): Market =
            entries.firstOrNull { it.configName == name }
                ?: throw IllegalArgumentException(
                    "Invalid binance.market: '$name'. Expected one of ${entries.map { it.configName }}"
                )
    }
}
