package io.github.hps03.webhook.ingestion.exception;

/**
 * Kafka did not confirm the write in time. Mapped to HTTP 503 so the gateway retries.
 * Retrying is safe because downstream processing is idempotent.
 */
public class EventPublishException extends RuntimeException {
    public EventPublishException(String message, Throwable cause) {
        super(message, cause);
    }
}
