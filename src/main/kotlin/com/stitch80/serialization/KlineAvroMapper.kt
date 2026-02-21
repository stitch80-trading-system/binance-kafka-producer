package com.stitch80.serialization

import com.stitch80.model.BinanceKlineEvent
import org.apache.avro.Schema
import org.apache.avro.generic.GenericData
import org.apache.avro.generic.GenericRecord

/**
 * Converts BinanceKlineEvent data classes into Avro GenericRecords.
 */
class KlineAvroMapper {

    val schema: Schema = Schema.Parser().parse(
        this::class.java.getResourceAsStream("/avro/KlineEvent.avsc")
            ?: throw IllegalStateException("KlineEvent.avsc not found on classpath")
    )

    fun toGenericRecord(event: BinanceKlineEvent, ingestionTime: Long): GenericRecord {
        return GenericData.Record(schema).apply {
            put("symbol", event.symbol)
            put("eventTime", event.eventTime)
            put("interval", event.kline.interval)
            put("openTime", event.kline.openTime)
            put("closeTime", event.kline.closeTime)
            put("open", event.kline.open)
            put("high", event.kline.high)
            put("low", event.kline.low)
            put("close", event.kline.close)
            put("baseVolume", event.kline.baseVolume)
            put("quoteVolume", event.kline.quoteVolume)
            put("numberOfTrades", event.kline.numberOfTrades)
            put("isClosed", event.kline.isClosed)
            put("takerBuyBaseVolume", event.kline.takerBuyBaseVolume)
            put("takerBuyQuoteVolume", event.kline.takerBuyQuoteVolume)
            put("ingestionTime", ingestionTime)
        }
    }
}
