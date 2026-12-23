package com.stitch80

import com.stitch80.config.AppConfig
import com.stitch80.kafka.KafkaAvroProducer
import com.stitch80.kline.KlineBackfill
import com.stitch80.kline.KlineSequencer
import com.stitch80.metrics.AppMetrics
import com.stitch80.serialization.KlineAvroMapper
import com.stitch80.serialization.TradeAvroMapper
import com.stitch80.warmup.BinanceRestClient
import com.stitch80.websocket.BinanceWebSocketClient
import com.typesafe.config.ConfigFactory
import org.apache.avro.generic.GenericRecord
import org.apache.kafka.clients.producer.MockProducer
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.serialization.Serializer
import org.apache.kafka.common.serialization.StringSerializer
import java.time.Clock
import java.time.Instant
import java.time.ZoneId
import java.time.ZoneOffset

/** A clock that moves only when told to. */
class TestClock(var now: Long) : Clock() {
    override fun millis() = now
    override fun instant(): Instant = Instant.ofEpochMilli(now)
    override fun getZone(): ZoneId = ZoneOffset.UTC
    override fun withZone(zone: ZoneId): Clock = this
}

/** The application configuration with the given HOCON laid over it. */
fun appConfig(overrides: String = ""): AppConfig =
    AppConfig.load(ConfigFactory.parseString(overrides).withFallback(ConfigFactory.load()).resolve())

/** The real producer wrapper on top of an in-memory Kafka producer. */
class FakeKafka(config: AppConfig = appConfig()) {
    val mock = MockProducer(true, StringSerializer(), Serializer<GenericRecord> { _, _ -> ByteArray(0) })
    val producer = KafkaAvroProducer(config.kafka, AppMetrics(), mock)

    val records: List<ProducerRecord<String, GenericRecord>> get() = mock.history().toList()

    val sequencer = KlineSequencer(config.kafka, producer)

    fun client(config: AppConfig, nanoTime: () -> Long = System::nanoTime): BinanceWebSocketClient {
        val mapper = KlineAvroMapper()
        val backfill = KlineBackfill(config.binance, BinanceRestClient(config.warmup), sequencer, mapper)
        return BinanceWebSocketClient(
            config.binance, config.kafka, producer, TradeAvroMapper(), mapper, AppMetrics(), sequencer, backfill, nanoTime = nanoTime
        )
    }

    fun openTimes(topic: String): List<Long> =
        records.filter { it.topic() == topic }.map { it.value().get("openTime") as Long }
}

/** A combined stream kline message as documented for USDT-M futures. */
fun klineMessage(openTime: Long, closeTime: Long, closed: Boolean, interval: String = "1m") =
    """{"stream":"btcusdt@kline_$interval","data":{"e":"kline","E":$closeTime,"s":"BTCUSDT","k":{""" +
        """"t":$openTime,"T":$closeTime,"s":"BTCUSDT","i":"$interval","f":100,"L":200,""" +
        """"o":"0.0010","c":"0.0020","h":"0.0025","l":"0.0015","v":"1000","n":100,"x":$closed,""" +
        """"q":"1.0000","V":"500","Q":"0.500","B":"123456"}}}"""

/** One REST kline row. */
fun klineRow(openTime: Long, closeTime: Long) =
    """[$openTime,"1.0","2.0","0.5","1.5","10",$closeTime,"15",100,"5","7.5","0"]"""
