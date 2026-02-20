package com.example.producer.serialization

import com.example.producer.model.BinanceTradeEvent
import org.apache.avro.Schema
import org.apache.avro.generic.GenericData
import org.apache.avro.generic.GenericRecord

/**
 * Converts BinanceTradeEvent data classes into Avro GenericRecords.
 *
 * We use GenericRecord instead of generated SpecificRecord classes to keep the
 * build simpler — no code generation step needed. In a production codebase with
 * many schemas, you'd typically use the Avro Gradle plugin to generate typed classes.
 */
class TradeAvroMapper {

    // Load the schema from the classpath (same .avsc file used by Schema Registry)
    val schema: Schema = Schema.Parser().parse(
        this::class.java.getResourceAsStream("/avro/TradeEvent.avsc")
            ?: throw IllegalStateException("TradeEvent.avsc not found on classpath")
    )

    fun toGenericRecord(event: BinanceTradeEvent, ingestionTime: Long): GenericRecord {
        return GenericData.Record(schema).apply {
            put("tradeId", event.tradeId)
            put("symbol", event.symbol)
            put("price", event.price)
            put("quantity", event.quantity)
            put("buyerOrderId", event.buyerOrderId)
            put("sellerOrderId", event.sellerOrderId)
            put("eventTime", event.eventTime)
            put("tradeTime", event.tradeTime)
            put("isBuyerMaker", event.isBuyerMaker)
            put("ingestionTime", ingestionTime)
        }
    }
}
