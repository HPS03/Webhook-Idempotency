package io.github.hps03.webhook.ingestion.exception;

import java.util.List;

/** Authenticated but structurally invalid payload. Mapped to HTTP 400. */
public class InvalidPayloadException extends RuntimeException {

    private final List<FieldViolation> violations;

    public InvalidPayloadException(String message, List<FieldViolation> violations) {
        super(message);
        this.violations = List.copyOf(violations);
    }

    public List<FieldViolation> violations() {
        return violations;
    }

    public record FieldViolation(String field, String message) {
    }
}
