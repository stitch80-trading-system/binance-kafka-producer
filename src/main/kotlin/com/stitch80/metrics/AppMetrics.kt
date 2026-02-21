package com.stitch80.metrics

import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.binder.jvm.*
import io.micrometer.core.instrument.binder.system.ProcessorMetrics
import io.micrometer.core.instrument.binder.system.UptimeMetrics
import io.micrometer.prometheusmetrics.PrometheusConfig
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry

/**
 * Central metrics registry for the application.
 *
 * Registers:
 *   JVM    — memory (heap/non-heap), GC pause/count, threads, class loading, heap pressure
 *   System — CPU usage (process + system), uptime
 *   App    — Kafka records sent/failed (counters), WebSocket messages processed (counter),
 *            WebSocket reconnect attempts (counter)
 *
 * All application metrics use the "binance_producer" prefix for easy filtering in Grafana.
 */
class AppMetrics {

    val registry: PrometheusMeterRegistry = PrometheusMeterRegistry(PrometheusConfig.DEFAULT)

    // ── Kafka metrics ──────────────────────────────────────────────────────────
    val kafkaRecordsSent: Counter = Counter.builder("binance_producer.kafka.records.sent")
        .description("Total Avro records successfully sent to Kafka")
        .register(registry)

    val kafkaRecordsFailed: Counter = Counter.builder("binance_producer.kafka.records.failed")
        .description("Total Kafka send failures")
        .register(registry)

    // ── WebSocket metrics ──────────────────────────────────────────────────────
    val wsMessagesProcessed: Counter = Counter.builder("binance_producer.websocket.messages.processed")
        .description("Total WebSocket messages successfully processed")
        .register(registry)

    val wsReconnects: Counter = Counter.builder("binance_producer.websocket.reconnects")
        .description("Total WebSocket reconnection attempts")
        .register(registry)

    init {
        // JVM binders
        JvmMemoryMetrics().bindTo(registry)       // heap + non-heap pools
        JvmGcMetrics().bindTo(registry)           // GC pause duration + count
        JvmHeapPressureMetrics().bindTo(registry) // GC overhead ratio
        JvmThreadMetrics().bindTo(registry)       // live, daemon, peak threads
        ClassLoaderMetrics().bindTo(registry)     // loaded / unloaded classes

        // System binders
        ProcessorMetrics().bindTo(registry)       // process CPU usage, system CPU usage
        UptimeMetrics().bindTo(registry)          // process uptime + start time
    }
}
