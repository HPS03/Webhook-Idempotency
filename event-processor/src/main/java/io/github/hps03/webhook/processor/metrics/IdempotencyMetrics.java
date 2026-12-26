package io.github.hps03.webhook.processor.metrics;

import io.github.hps03.webhook.processor.service.ProcessingOutcome;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Custom metrics for the processor. In Prometheus they appear as:
 * events_processed_total{outcome}, duplicates_blocked_total{layer}, lock_wait_time_seconds,
 * processing_latency_seconds, redis_degraded_total{operation}, retries_total,
 * events_dead_lettered_total{source}, dlq_size, outbox_pending, outbox_published_total.
 */
@Component
public class IdempotencyMetrics {

    private final MeterRegistry registry;
    private final Timer lockWait;
    private final Timer processingLatency;
    private final Counter retries;
    private final AtomicLong dlqSize = new AtomicLong();
    private final AtomicLong outboxPending = new AtomicLong();

    public IdempotencyMetrics(MeterRegistry registry) {
        this.registry = registry;
        this.lockWait = Timer.builder("lock.wait.time")
                .description("Time spent waiting for the per-payment Redisson lock")
                .publishPercentileHistogram()
                .register(registry);
        this.processingLatency = Timer.builder("processing.latency")
                .description("End-to-end processing time of one event in the consumer")
                .publishPercentileHistogram()
                .register(registry);
        this.retries = Counter.builder("retries")
                .description("Failed delivery attempts that will be retried by the Kafka error handler")
                .register(registry);
        // Gauges read an AtomicLong refreshed on a schedule, so a Prometheus scrape never hits the DB.
        registry.gauge("dlq.size", dlqSize);
        registry.gauge("outbox.pending", outboxPending);

        // Register every tagged counter at 0 up front. A Prometheus series only exists after its
        // first increment, and "no data" can't be told apart from "broken" on a dashboard or in
        // an alert (e.g. duplicates_blocked{layer="db"} or events_dead_lettered stay at 0 for days).
        for (ProcessingOutcome outcome : ProcessingOutcome.values()) {
            Counter.builder("events.processed").tag("outcome", outcome.name().toLowerCase()).register(registry);
        }
        for (String layer : new String[]{"redis", "db"}) {
            Counter.builder("duplicates.blocked").tag("layer", layer).register(registry);
        }
        for (String source : new String[]{"kafka", "parked"}) {
            Counter.builder("events.dead_lettered").tag("source", source).register(registry);
        }
        for (String op : new String[]{"dedup_claim", "dedup_check", "dedup_mark_done", "dedup_release", "lock"}) {
            Counter.builder("redis.degraded").tag("operation", op).register(registry);
        }
        Counter.builder("outbox.published").register(registry);
    }

    public void retry() {
        retries.increment();
    }

    /** source = "kafka" (via the DLT) or "parked" (gave up waiting for a predecessor). */
    public void deadLettered(String source) {
        Counter.builder("events.dead_lettered").tag("source", source).register(registry).increment();
    }

    public void outboxPublished(int count) {
        Counter.builder("outbox.published").register(registry).increment(count);
    }

    public void setDlqSize(long size) {
        dlqSize.set(size);
    }

    public void setOutboxPending(long pending) {
        outboxPending.set(pending);
    }

    public void processed(ProcessingOutcome outcome) {
        Counter.builder("events.processed").tag("outcome", outcome.name().toLowerCase())
                .register(registry).increment();
    }

    /** layer = "redis" (Layer 1 fast path) or "db" (Layer 3 unique key). */
    public void duplicateBlocked(String layer) {
        Counter.builder("duplicates.blocked").tag("layer", layer).register(registry).increment();
    }

    /** Redis failed and we fell back to DB-only guarantees. Should be 0 in a healthy system. */
    public void redisDegraded(String operation) {
        Counter.builder("redis.degraded").tag("operation", operation).register(registry).increment();
    }

    public Timer lockWait() {
        return lockWait;
    }

    public Timer processingLatency() {
        return processingLatency;
    }
}
