package io.github.hps03.webhook.processor.outbox;

import io.github.hps03.webhook.processor.config.ProcessorProperties;
import io.github.hps03.webhook.processor.entity.OutboxEvent;
import io.github.hps03.webhook.processor.metrics.IdempotencyMetrics;
import io.github.hps03.webhook.processor.repository.OutboxEventRepository;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * Relays outbox rows to the {@code order-events} topic.
 *
 * <p>Per batch, in one DB transaction: lock up to N unpublished rows (SKIP LOCKED), send them all
 * to Kafka asynchronously, wait for the acks, set published_at on the acked ones, commit.
 *
 * <p><b>Delivery is at-least-once, by design.</b> If we crash after Kafka acked but before the
 * commit, the rows are still unpublished and get sent again. Consumers dedup on the eventId
 * header. Getting exactly-once here would need Kafka transactions spanning DB and broker, which
 * do not exist. That is the same trade-off this whole project makes for the gateway.
 *
 * <p><b>Ordering.</b> Key = orderId, so one order's events go to one partition, oldest first.
 * If a send fails mid-batch, a later event for the same order may already be out; the failed one
 * goes out on the next poll. Consumers use orderVersion to ignore anything older than what they
 * have. (Polling a table also means up to poll-interval of latency; CDC with Debezium would read
 * the WAL instead. A poller is simpler to run and to reason about.)
 */
@Component
public class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);

    private final OutboxEventRepository outbox;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final TransactionTemplate transactionTemplate;
    private final ProcessorProperties properties;
    private final IdempotencyMetrics metrics;

    public OutboxPublisher(OutboxEventRepository outbox, KafkaTemplate<String, String> kafkaTemplate,
                           TransactionTemplate transactionTemplate, ProcessorProperties properties,
                           IdempotencyMetrics metrics) {
        this.outbox = outbox;
        this.kafkaTemplate = kafkaTemplate;
        this.transactionTemplate = transactionTemplate;
        this.properties = properties;
        this.metrics = metrics;
    }

    @Scheduled(fixedDelayString = "${app.outbox.poll-interval}")
    public void publishPending() {
        if (!properties.outbox().enabled()) {
            return;
        }
        int published;
        do {
            Integer count = transactionTemplate.execute(status -> publishBatch());
            published = count == null ? 0 : count;
        } while (published == properties.outbox().batchSize()); // keep draining while batches are full
        metrics.setOutboxPending(outbox.countByPublishedAtIsNull());
    }

    /** @return number of rows marked published */
    int publishBatch() {
        List<OutboxEvent> batch = outbox.lockNextBatch(properties.outbox().batchSize());
        if (batch.isEmpty()) {
            return 0;
        }
        String topic = properties.kafka().topics().orderEvents();
        List<CompletableFuture<SendResult<String, String>>> sends = new ArrayList<>(batch.size());
        for (OutboxEvent row : batch) {
            ProducerRecord<String, String> record = new ProducerRecord<>(topic, row.getAggregateId(), row.getPayload());
            record.headers().add("eventId", row.getId().toString().getBytes(StandardCharsets.UTF_8));
            record.headers().add("eventType", row.getEventType().getBytes(StandardCharsets.UTF_8));
            sends.add(kafkaTemplate.send(record));
        }

        int published = 0;
        long timeoutMs = properties.outbox().sendTimeout().toMillis();
        for (int i = 0; i < batch.size(); i++) {
            OutboxEvent row = batch.get(i);
            try {
                sends.get(i).get(timeoutMs, TimeUnit.MILLISECONDS);
                row.markPublished();   // dirty checking -> UPDATE at commit
                published++;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                row.markFailed("interrupted");
                break;
            } catch (Exception e) {
                row.markFailed(e.getMessage());
                log.warn("Outbox row {} not published (attempt {}): {}", row.getId(), row.getAttempts(), e.getMessage());
            }
        }
        metrics.outboxPublished(published);
        // Return the full size only if everything went out, so a failing broker does not spin the loop.
        return published == batch.size() ? published : 0;
    }

    /** Published rows are kept for a while (debugging, audit), then deleted. */
    @Scheduled(fixedDelayString = "PT1H", initialDelayString = "PT1M")
    public void purgePublished() {
        Instant cutoff = Instant.now().minus(properties.outbox().retention());
        Integer deleted = transactionTemplate.execute(s -> outbox.deletePublishedBefore(cutoff));
        if (deleted != null && deleted > 0) {
            log.info("Purged {} published outbox rows older than {}", deleted, cutoff);
        }
    }
}
