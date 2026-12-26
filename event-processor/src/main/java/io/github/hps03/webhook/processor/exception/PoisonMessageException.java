package io.github.hps03.webhook.processor.exception;

/**
 * The Kafka record cannot be turned into a valid event (bad JSON, missing fields).
 * Retrying cannot fix it, so it is NOT retryable (Phase 4 routes it straight to the DLT).
 */
public class PoisonMessageException extends RuntimeException {
    public PoisonMessageException(String message, Throwable cause) {
        super(message, cause);
    }
}
