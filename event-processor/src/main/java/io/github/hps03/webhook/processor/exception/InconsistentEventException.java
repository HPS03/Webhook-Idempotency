package io.github.hps03.webhook.processor.exception;

/** Event data conflicts with stored data (e.g. orderId already bound to another payment). Not retryable. */
public class InconsistentEventException extends RuntimeException {
    public InconsistentEventException(String message) {
        super(message);
    }
}
