package io.github.hps03.webhook.ingestion.service;

import io.github.hps03.webhook.common.event.PaymentWebhookEvent;
import io.github.hps03.webhook.ingestion.exception.EventPublishException;
import io.github.hps03.webhook.ingestion.exception.InvalidPayloadException;
import io.github.hps03.webhook.ingestion.messaging.PaymentEventPublisher;
import io.github.hps03.webhook.ingestion.security.InvalidSignatureException;
import io.github.hps03.webhook.ingestion.security.SignatureVerifier;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

/**
 * The ingestion pipeline: authenticate -> parse and validate -> hand off to Kafka.
 *
 * <p>Deliberately NO deduplication here. Ingestion only guarantees "nothing accepted is lost".
 * Deduplication needs shared state (Redis/DB) and belongs in one place, the processor.
 * Keeping this service stateless means it scales horizontally and stays fast.
 */
@Service
public class WebhookIngestionService {

    private static final Logger log = LoggerFactory.getLogger(WebhookIngestionService.class);

    private final SignatureVerifier signatureVerifier;
    private final WebhookPayloadParser payloadParser;
    private final PaymentEventPublisher publisher;
    private final MeterRegistry meterRegistry;

    public WebhookIngestionService(SignatureVerifier signatureVerifier, WebhookPayloadParser payloadParser,
                                   PaymentEventPublisher publisher, MeterRegistry meterRegistry) {
        this.signatureVerifier = signatureVerifier;
        this.payloadParser = payloadParser;
        this.publisher = publisher;
        this.meterRegistry = meterRegistry;
        // Pre-register at 0 so every outcome series exists before its first occurrence.
        for (String outcome : new String[]{"accepted", "rejected_signature", "rejected_payload", "publish_failed"}) {
            count(outcome, 0);
        }
    }

    public PaymentWebhookEvent ingest(String signatureHeader, byte[] rawBody) {
        try {
            signatureVerifier.verify(signatureHeader, rawBody);
        } catch (InvalidSignatureException e) {
            count("rejected_signature");
            log.warn("Rejected webhook: {}", e.reason());
            throw e;
        }

        PaymentWebhookEvent event;
        try {
            event = payloadParser.parse(rawBody);
        } catch (InvalidPayloadException e) {
            count("rejected_payload");
            throw e;
        }

        try {
            publisher.publish(event);
        } catch (EventPublishException e) {
            count("publish_failed");
            log.error("Failed to publish eventId={} paymentId={}", event.eventId(), event.paymentId(), e);
            throw e;
        }

        count("accepted");
        log.debug("Accepted eventId={} type={} paymentId={}", event.eventId(), event.eventType(), event.paymentId());
        return event;
    }

    /** events_received_total{outcome=...}. Micrometer caches the counter, so this lookup is cheap. */
    private void count(String outcome) {
        count(outcome, 1);
    }

    private void count(String outcome, double amount) {
        Counter.builder("events.received")
                .description("Webhooks received by the ingestion API, by outcome")
                .tag("outcome", outcome)
                .register(meterRegistry)
                .increment(amount);
    }
}
