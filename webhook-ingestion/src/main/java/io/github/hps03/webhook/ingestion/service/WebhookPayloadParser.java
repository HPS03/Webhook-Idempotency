package io.github.hps03.webhook.ingestion.service;

import com.fasterxml.jackson.core.JacksonException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.exc.InvalidFormatException;
import io.github.hps03.webhook.common.event.PaymentWebhookEvent;
import io.github.hps03.webhook.ingestion.exception.InvalidPayloadException;
import io.github.hps03.webhook.ingestion.exception.InvalidPayloadException.FieldViolation;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validator;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.Comparator;
import java.util.List;
import java.util.Set;

/**
 * Turns raw bytes into a validated {@link PaymentWebhookEvent}.
 *
 * <p>Why parse by hand instead of {@code @Valid @RequestBody PaymentWebhookEvent}? Signature
 * verification needs the exact raw bytes, so the controller receives {@code byte[]}. That also
 * gives the right order of checks: authenticate first, and only then spend CPU parsing
 * untrusted JSON.
 */
@Component
public class WebhookPayloadParser {

    private final ObjectMapper objectMapper;
    private final Validator validator;

    public WebhookPayloadParser(ObjectMapper objectMapper, Validator validator) {
        this.objectMapper = objectMapper;
        this.validator = validator;
    }

    public PaymentWebhookEvent parse(byte[] rawBody) {
        if (rawBody == null || rawBody.length == 0) {
            throw new InvalidPayloadException("Request body is empty", List.of());
        }

        PaymentWebhookEvent event;
        try {
            event = objectMapper.readValue(rawBody, PaymentWebhookEvent.class);
        } catch (InvalidFormatException e) {
            // e.g. eventType = "PAYMENT_MAYBE" (not in the enum) or a non-numeric amount
            String field = e.getPath().isEmpty() ? "body" : e.getPath().getLast().getFieldName();
            throw new InvalidPayloadException("Invalid value for field '" + field + "'",
                    List.of(new FieldViolation(field, "invalid value: " + e.getValue())));
        } catch (JacksonException e) {
            throw new InvalidPayloadException("Malformed JSON: " + e.getOriginalMessage(), List.of());
        } catch (IOException e) {
            throw new InvalidPayloadException("Unreadable body", List.of());
        }

        if (event == null) { // body was the literal "null"
            throw new InvalidPayloadException("Request body is empty", List.of());
        }

        Set<ConstraintViolation<PaymentWebhookEvent>> violations = validator.validate(event);
        if (!violations.isEmpty()) {
            List<FieldViolation> details = violations.stream()
                    .map(v -> new FieldViolation(v.getPropertyPath().toString(), v.getMessage()))
                    .sorted(Comparator.comparing(FieldViolation::field))
                    .toList();
            throw new InvalidPayloadException("Payload validation failed", details);
        }
        return event;
    }
}
