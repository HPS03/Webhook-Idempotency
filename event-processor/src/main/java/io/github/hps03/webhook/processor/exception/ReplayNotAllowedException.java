package io.github.hps03.webhook.processor.exception;

/** Replay requested for a dead letter that is not PENDING. Mapped to 409 Conflict. */
public class ReplayNotAllowedException extends RuntimeException {
    public ReplayNotAllowedException(String message) {
        super(message);
    }
}
