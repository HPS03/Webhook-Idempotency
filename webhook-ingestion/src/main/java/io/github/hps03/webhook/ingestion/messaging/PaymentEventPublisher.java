package io.github.hps03.webhook.ingestion.messaging;

import io.github.hps03.webhook.common.event.PaymentWebhookEvent;
import io.github.hps03.webhook.ingestion.config.KafkaTopicProperties;
import io.github.hps03.webhook.ingestion.exception.EventPublishException;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Publishes accepted webhooks to {@code payment-events}.
 *
 * <p><b>Key = paymentId.</b> Kafka hashes the key to pick a partition, so every event of one
 * payment lands on the same partition and is consumed in arrival order by one consumer.
 *
 * <p><b>Synchronous wait for the broker ack.</b> Our HTTP 200 is a promise to the gateway:
 * "I have it, stop retrying". We only make that promise after Kafka has durably stored the
 * record (acks=all). Fire-and-forget would be faster but could return 200 and then lose the
 * event if the broker write failed, and a payment gateway will not resend after a 200.
 * The cost is one broker round-trip (a few ms), which still keeps the endpoint fast.
 *
 * <p>If the ack times out we return 503. The write may still succeed later, and the gateway's
 * retry then produces a duplicate record. That is fine: the processor is idempotent. We
 * choose "maybe duplicate" over "maybe lost", which is the at-least-once trade-off.
 */
@Component
public class PaymentEventPublisher {

    public static final String HEADER_EVENT_ID = "eventId";
    public static final String HEADER_EVENT_TYPE = "eventType";

    private final KafkaTemplate<String, PaymentWebhookEvent> kafkaTemplate;
    private final KafkaTopicProperties properties;

    public PaymentEventPublisher(KafkaTemplate<String, PaymentWebhookEvent> kafkaTemplate,
                                 KafkaTopicProperties properties) {
        this.kafkaTemplate = kafkaTemplate;
        this.properties = properties;
    }

    public void publish(PaymentWebhookEvent event) {
        ProducerRecord<String, PaymentWebhookEvent> record =
                new ProducerRecord<>(properties.paymentEventsTopic(), event.paymentId(), event);
        // Headers let consumers and tools route or log without deserialising the payload.
        record.headers().add(HEADER_EVENT_ID, event.eventId().getBytes(StandardCharsets.UTF_8));
        record.headers().add(HEADER_EVENT_TYPE, event.eventType().name().getBytes(StandardCharsets.UTF_8));

        try {
            kafkaTemplate.send(record).get(properties.publishTimeout().toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new EventPublishException("Interrupted while publishing " + event.eventId(), e);
        } catch (ExecutionException | TimeoutException e) {
            throw new EventPublishException("Kafka did not acknowledge " + event.eventId(), e);
        } catch (RuntimeException e) {
            // e.g. metadata fetch timeout (max.block.ms) when the broker is down
            throw new EventPublishException("Kafka unavailable for " + event.eventId(), e);
        }
    }
}
