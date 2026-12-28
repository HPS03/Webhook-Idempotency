package io.github.hps03.webhook.processor.deadletter;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.hps03.webhook.common.event.PaymentWebhookEvent;
import io.github.hps03.webhook.processor.entity.DeadLetterEvent;
import io.github.hps03.webhook.processor.exception.DeadLetterNotFoundException;
import io.github.hps03.webhook.processor.exception.PoisonMessageException;
import io.github.hps03.webhook.processor.exception.ReplayFailedException;
import io.github.hps03.webhook.processor.exception.ReplayNotAllowedException;
import io.github.hps03.webhook.processor.messaging.EventPayloadParser;
import io.github.hps03.webhook.processor.metrics.IdempotencyMetrics;
import io.github.hps03.webhook.processor.repository.DeadLetterEventRepository;
import io.github.hps03.webhook.processor.service.IdempotentEventProcessor;
import io.github.hps03.webhook.processor.service.ProcessingOutcome;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/** Stores, lists, replays and discards dead letters. */
@Service
public class DeadLetterService {

    private static final Logger log = LoggerFactory.getLogger(DeadLetterService.class);

    private final DeadLetterEventRepository repository;
    private final EventPayloadParser parser;
    private final IdempotentEventProcessor processor;
    private final TransactionTemplate tx;
    private final ObjectMapper objectMapper;
    private final IdempotencyMetrics metrics;

    public DeadLetterService(DeadLetterEventRepository repository, EventPayloadParser parser,
                             IdempotentEventProcessor processor, TransactionTemplate tx,
                             ObjectMapper objectMapper, IdempotencyMetrics metrics) {
        this.repository = repository;
        this.parser = parser;
        this.processor = processor;
        this.tx = tx;
        this.objectMapper = objectMapper;
        this.metrics = metrics;
    }

    /**
     * Persists a record from payment-events.DLT. The original coordinates and the exception come
     * from headers added by Spring's DeadLetterPublishingRecoverer.
     */
    public void recordFromKafka(ConsumerRecord<String, String> record) {
        Headers h = record.headers();
        String sourceTopic = stringHeader(h, KafkaHeaders.DLT_ORIGINAL_TOPIC, record.topic());
        Integer sourcePartition = intHeader(h, KafkaHeaders.DLT_ORIGINAL_PARTITION, record.partition());
        Long sourceOffset = longHeader(h, KafkaHeaders.DLT_ORIGINAL_OFFSET, record.offset());
        String errorClass = stringHeader(h, KafkaHeaders.DLT_EXCEPTION_CAUSE_FQCN,
                stringHeader(h, KafkaHeaders.DLT_EXCEPTION_FQCN, null));
        String errorMessage = stringHeader(h, KafkaHeaders.DLT_EXCEPTION_MESSAGE, null);

        // Best effort: poison payloads may not be JSON at all.
        String eventId = jsonField(record.value(), "eventId");
        String paymentId = jsonField(record.value(), "paymentId");

        Integer inserted = tx.execute(s -> repository.insertIfAbsent(eventId, paymentId != null ? paymentId : record.key(),
                sourceTopic, sourcePartition, sourceOffset, record.key(), record.value(), errorClass, truncate(errorMessage)));
        if (inserted != null && inserted > 0) {
            metrics.deadLettered("kafka");
            log.warn("Dead letter stored: eventId={} from {}-{}@{} error={}", eventId, sourceTopic, sourcePartition,
                    sourceOffset, errorClass);
        }
        refreshDlqSize();
    }

    public Page<DeadLetterEvent> list(DeadLetterEvent.Status status, int page, int size) {
        return repository.findByStatusOrderByCreatedAtDesc(status, PageRequest.of(page, Math.min(size, 100)));
    }

    public DeadLetterEvent get(long id) {
        return repository.findById(id).orElseThrow(() -> new DeadLetterNotFoundException(id));
    }

    /**
     * Reprocesses a dead letter through Layers 2 and 3 (see IdempotentEventProcessor#replay).
     * Safe to call twice or concurrently: the event can still take effect at most once.
     */
    public ReplayResult replay(long id) {
        DeadLetterEvent dl = get(id);
        if (dl.getStatus() != DeadLetterEvent.Status.PENDING) {
            throw new ReplayNotAllowedException("Dead letter " + id + " is " + dl.getStatus() + ", only PENDING can be replayed");
        }
        PaymentWebhookEvent event;
        try {
            event = parser.parse(dl.getPayload());
        } catch (PoisonMessageException e) {
            // Replaying cannot fix an unparseable payload. The operator should discard it
            // (and fix the producer).
            throw new ReplayNotAllowedException("Dead letter " + id + " has an unparseable payload: " + e.getMessage()
                    + ". Discard it instead.");
        }

        ProcessingOutcome outcome;
        try {
            outcome = processor.replay(event);
        } catch (RuntimeException e) {
            tx.executeWithoutResult(s -> repository.findById(id)
                    .ifPresent(row -> row.markReplayFailed(e.getClass().getName(), truncate(e.getMessage()))));
            throw new ReplayFailedException(id, e);
        }
        tx.executeWithoutResult(s -> repository.findById(id).ifPresent(DeadLetterEvent::markReplayed));
        refreshDlqSize();
        log.info("Dead letter {} (eventId={}) replayed: {}", id, event.eventId(), outcome);
        return new ReplayResult(id, event.eventId(), outcome);
    }

    public void discard(long id) {
        tx.executeWithoutResult(s -> {
            DeadLetterEvent dl = get(id);
            if (dl.getStatus() != DeadLetterEvent.Status.PENDING) {
                throw new ReplayNotAllowedException("Dead letter " + id + " is " + dl.getStatus());
            }
            dl.markDiscarded();
        });
        refreshDlqSize();
    }

    /** Keeps the dlq_size gauge fresh even when rows change outside this service. */
    @Scheduled(fixedDelay = 10_000)
    public void refreshDlqSize() {
        metrics.setDlqSize(repository.countByStatus(DeadLetterEvent.Status.PENDING));
    }

    public record ReplayResult(long deadLetterId, String eventId, ProcessingOutcome outcome) {
    }

    // ------------------------------------------------------------------ header helpers

    private static String stringHeader(Headers headers, String name, String fallback) {
        Header h = headers.lastHeader(name);
        return h == null || h.value() == null ? fallback : new String(h.value(), StandardCharsets.UTF_8);
    }

    private static Integer intHeader(Headers headers, String name, int fallback) {
        Header h = headers.lastHeader(name);
        return h == null || h.value() == null || h.value().length != 4 ? fallback : ByteBuffer.wrap(h.value()).getInt();
    }

    private static Long longHeader(Headers headers, String name, long fallback) {
        Header h = headers.lastHeader(name);
        return h == null || h.value() == null || h.value().length != 8 ? fallback : ByteBuffer.wrap(h.value()).getLong();
    }

    private String jsonField(String json, String field) {
        if (json == null) {
            return null;
        }
        try {
            JsonNode node = objectMapper.readTree(json);
            JsonNode value = node == null ? null : node.get(field);
            return value == null || !value.isTextual() ? null : truncate64(value.asText());
        } catch (Exception e) {
            return null;
        }
    }

    private static String truncate64(String s) {
        return s.length() > 64 ? s.substring(0, 64) : s;
    }

    private static String truncate(String s) {
        return s == null ? null : s.length() > 2000 ? s.substring(0, 2000) : s;
    }
}
