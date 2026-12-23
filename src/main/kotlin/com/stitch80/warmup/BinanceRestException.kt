package com.stitch80.warmup

/**
 * A failed Binance REST request.
 *
 * @param retryable whether the same request can succeed if repeated (network error, 5xx, 429)
 * @param rateLimited whether Binance is throttling or banning this IP (429, 418)
 * @param retryAfterMs how long Binance asked to wait, if it said so
 */
class BinanceRestException(
    message: String,
    val retryable: Boolean = false,
    val rateLimited: Boolean = false,
    val retryAfterMs: Long? = null,
    cause: Throwable? = null,
) : RuntimeException(message, cause)
