package com.stitch80.kafka

import com.stitch80.config.KafkaConfig
import com.stitch80.metrics.AppMetrics
import io.confluent.kafka.serializers.KafkaAvroSerializer
import io.confluent.kafka.serializers.KafkaAvroSerializerConfig
import mu.KotlinLogging
import org.apache.avro.generic.GenericRecord
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.Producer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.clients.producer.RecordMetadata
import org.apache.kafka.common.header.Headers
import org.apache.kafka.common.serialization.StringSerializer
import java.util.*
import java.util.concurrent.atomic.AtomicLong

/**
 * Wraps KafkaProducer with Avro serialization and basic metrics.
 *
 * Key design decisions:
 * - Each symbol gets its own topic (raw.binance.trades.<symbol> / raw.binance.klines.<symbol>.<interval>).
 * - Uses the symbol as the Kafka message key for partition affinity → preserves per-symbol ordering.
 * - Async send with callback — we don't block the WebSocket listener thread.
 * - Tracks sent/failed counts for basic observability via Micrometer counters.
 */
class KafkaAvroProducer(
    private val config: KafkaConfig,
    private val metrics: AppMetrics,
    private val producer: Producer<String, GenericRecord> = createProducer(config),
) : AutoCloseable {

    companion object {
        private val logger = KotlinLogging.logger {}

        private fun createProducer(config: KafkaConfig): Producer<String, GenericRecord> {
            val props = Properties().apply {
                put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers)
                put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
                put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer::class.java.name)
                put(KafkaAvroSerializerConfig.SCHEMA_REGISTRY_URL_CONFIG, config.schemaRegistryUrl)

                // Durability & batching settings from config
                put(ProducerConfig.ACKS_CONFIG, config.acks)
                put(ProducerConfig.RETRIES_CONFIG, config.retries)
                put(ProducerConfig.LINGER_MS_CONFIG, config.lingerMs)
                put(ProducerConfig.BATCH_SIZE_CONFIG, config.batchSize)
                put(ProducerConfig.COMPRESSION_TYPE_CONFIG, config.compressionType)

                // Idempotent producer — prevents duplicates on retries
                put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true)
            }

            logger.info {
                "Kafka producer initialized — broker: ${config.bootstrapServers}, " +
                        "trade prefix: ${config.tradeTopicPrefix}, kline prefix: ${config.klineTopicPrefix}"
            }
            return KafkaProducer(props)
        }
    }

    private val sentCount = AtomicLong(0)
    private val failedCount = AtomicLong(0)

    /**
     * Sends a record to the given topic asynchronously.
     * Uses the symbol as the key for partition affinity within a topic.
     *
     * @param headers optional Kafka headers to attach to the record (e.g. warmup reset marker)
     */
    fun send(topic: String, symbol: String, record: GenericRecord, headers: Headers? = null) {
        val producerRecord = if (headers != null) {
            ProducerRecord(topic, null, null, symbol, record, headers)
        } else {
            ProducerRecord(topic, symbol, record)
        }

        producer.send(producerRecord) { metadata: RecordMetadata?, exception: Exception? ->
            if (exception != null) {
                failedCount.incrementAndGet()
                metrics.kafkaRecordsFailed.increment()
                logger.error(exception) { "Failed to send record for $symbol to $topic" }
            } else {
                val count = sentCount.incrementAndGet()
                metrics.kafkaRecordsSent.increment()
                if (count % 1000 == 0L) {
                    logger.info {
                        "Sent $count records — latest: topic=${metadata?.topic()}, " +
                                "partition=${metadata?.partition()}, offset=${metadata?.offset()}"
                    }
                }
            }
        }
    }

    /**
     * Flushes all buffered records to the broker.
     * Blocks until all pending sends complete.
     * Used by WarmupService to ensure all historical records are written before WebSocket starts.
     */
    fun flush() {
        logger.info { "Flushing Kafka producer — ${sentCount.get()} records sent so far..." }
        producer.flush()
    }

    fun getSentCount(): Long = sentCount.get()
    fun getFailedCount(): Long = failedCount.get()

    override fun close() {
        logger.info { "Closing Kafka producer — flushing pending records..." }
        producer.flush()
        producer.close()
        logger.info { "Kafka producer closed. Total sent: ${sentCount.get()}, failed: ${failedCount.get()}" }
    }
}
