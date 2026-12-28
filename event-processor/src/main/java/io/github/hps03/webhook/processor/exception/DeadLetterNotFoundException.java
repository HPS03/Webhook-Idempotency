package io.github.hps03.webhook.processor.exception;

public class DeadLetterNotFoundException extends RuntimeException {
    public DeadLetterNotFoundException(long id) {
        super("No dead letter with id " + id);
    }
}
