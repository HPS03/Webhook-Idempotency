package io.github.hps03.webhook.processor.exception;

/**
 * Another worker held the payment lock longer than our wait time. Transient, so it IS
 * retryable: the Kafka error handler retries it with backoff.
 */
public class LockAcquisitionException extends RuntimeException {
    public LockAcquisitionException(String paymentId) {
        super("Could not acquire lock for payment " + paymentId);
    }
}
