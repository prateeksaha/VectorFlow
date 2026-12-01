package com.vectorflow.ingestion.metrics;

import io.micrometer.core.instrument.*;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Central Micrometer metrics facade for the ingestion pipeline.
 *
 * <p>All metrics are prefixed {@code vectorflow_ingestion_} and exported
 * via the Prometheus scrape endpoint at {@code /actuator/prometheus}.
 *
 * <p>Metrics registered:
 * <ul>
 *   <li>{@code vectorflow_ingestion_events_total}         – counter by eventType + outcome.</li>
 *   <li>{@code vectorflow_ingestion_embedding_latency_ms} – histogram of per-chunk embedding time.</li>
 *   <li>{@code vectorflow_ingestion_qdrant_upsert_latency_ms} – histogram of Qdrant upsert time.</li>
 *   <li>{@code vectorflow_ingestion_dlq_total}            – counter of events routed to DLQ.</li>
 *   <li>{@code vectorflow_ingestion_idempotency_skips_total} – counter of duplicate-skipped events.</li>
 *   <li>{@code vectorflow_ingestion_consumer_lag}         – gauge tracking approximate consumer lag.</li>
 * </ul>
 */
@Slf4j
@Component
public class IngestionMetrics {

    private final MeterRegistry   registry;
    private final AtomicLong      consumerLag = new AtomicLong(0);

    public IngestionMetrics(MeterRegistry registry) {
        this.registry = registry;
        // Register the consumer-lag gauge once at startup
        Gauge.builder("vectorflow_ingestion_consumer_lag", consumerLag, AtomicLong::get)
                .description("Approximate Kafka consumer lag (records behind latest offset)")
                .register(registry);
    }

    /* ── event counters ─────────────────────────────────────────────────── */

    public void recordEventProcessed(String eventType, String outcome) {
        registry.counter("vectorflow_ingestion_events_total",
                "eventType", eventType,
                "outcome",   outcome
        ).increment();
    }

    public void recordDlq(String eventType) {
        registry.counter("vectorflow_ingestion_dlq_total",
                "eventType", eventType
        ).increment();
    }

    public void recordIdempotencySkip() {
        registry.counter("vectorflow_ingestion_idempotency_skips_total").increment();
    }

    /* ── latency timers ─────────────────────────────────────────────────── */

    /** Call before the embedding API call; pass the returned sample to {@link #stopEmbeddingTimer}. */
    public Timer.Sample startEmbeddingTimer() {
        return Timer.start(registry);
    }

    public void stopEmbeddingTimer(Timer.Sample sample, String outcome) {
        sample.stop(Timer.builder("vectorflow_ingestion_embedding_latency_ms")
                .description("Per-chunk embedding latency")
                .tag("outcome", outcome)
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(registry));
    }

    public Timer.Sample startQdrantUpsertTimer() {
        return Timer.start(registry);
    }

    public void stopQdrantUpsertTimer(Timer.Sample sample, String outcome) {
        sample.stop(Timer.builder("vectorflow_ingestion_qdrant_upsert_latency_ms")
                .description("Qdrant upsert latency per batch")
                .tag("outcome", outcome)
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(registry));
    }

    /* ── consumer lag ───────────────────────────────────────────────────── */

    /** Updated by the Kafka listener after each poll. */
    public void updateConsumerLag(long lag) {
        consumerLag.set(lag);
    }
}
