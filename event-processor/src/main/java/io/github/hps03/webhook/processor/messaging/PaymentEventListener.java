package io.github.hps03.webhook.processor.messaging;

import io.github.hps03.webhook.common.event.PaymentWebhookEvent;
import io.github.hps03.webhook.processor.service.IdempotentEventProcessor;
import io.github.hps03.webhook.processor.service.ProcessingOutcome;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Kafka entry point. Thin: parse, delegate, acknowledge.
 *
 * <p><b>Manual ack, only after success.</b> {@code acknowledge()} is called only after the
 * processor returned, i.e. the DB transaction committed (or the event was a known duplicate).
 * If we crash before that, the offset is not committed and Kafka redelivers the record.
 * Redelivery is safe because processing is idempotent. That is "at-least-once delivery +
 * idempotent processing = exactly-once effect". With auto-commit, an offset could be committed
 * for a record we never finished, and that event would be silently lost.
 *
 * <p>If processing throws, we do NOT ack; the container's error handler re-seeks and retries
 * (backoff + DLT configured in Phase 4).
 */
@Component
public class PaymentEventListener {

    private static final Logger log = LoggerFactory.getLogger(PaymentEventListener.class);

    private final EventPayloadParser parser;
    private final IdempotentEventProcessor processor;

    public PaymentEventListener(EventPayloadParser parser, IdempotentEventProcessor processor) {
        this.parser = parser;
        this.processor = processor;
    }

    // idIsGroup = false: without it Spring Kafka uses the listener id as the consumer group and
    // silently ignores spring.kafka.consumer.group-id ("event-processor").
    @KafkaListener(id = "payment-events-listener", idIsGroup = false, topics = "${app.kafka.topics.payment-events}")
    public void onMessage(ConsumerRecord<String, String> record, Acknowledgment ack) {
        PaymentWebhookEvent event = parser.parse(record.value());
        ProcessingOutcome outcome = processor.process(event);
        ack.acknowledge();
        log.debug("eventId={} type={} paymentId={} partition={} offset={} -> {}", event.eventId(), event.eventType(),
                event.paymentId(), record.partition(), record.offset(), outcome);
    }
}
