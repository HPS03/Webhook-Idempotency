package io.github.hps03.webhook.processor.messaging;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.hps03.webhook.common.event.PaymentWebhookEvent;
import io.github.hps03.webhook.processor.exception.PoisonMessageException;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validator;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Parses the record value ourselves instead of using Spring Kafka's JsonDeserializer. A broken
 * record then surfaces as a normal, classifiable exception inside the listener (routed to the
 * DLT in Phase 4) rather than failing inside the deserializer before our code runs.
 * Validation is repeated here: never trust what is on a topic, other producers may write to it.
 */
@Component
public class EventPayloadParser {

    private final ObjectMapper objectMapper;
    private final Validator validator;

    public EventPayloadParser(ObjectMapper objectMapper, Validator validator) {
        this.objectMapper = objectMapper;
        this.validator = validator;
    }

    public PaymentWebhookEvent parse(String value) {
        if (value == null || value.isBlank()) {
            throw new PoisonMessageException("Empty record value", null);
        }
        PaymentWebhookEvent event;
        try {
            event = objectMapper.readValue(value, PaymentWebhookEvent.class);
        } catch (IOException e) {
            throw new PoisonMessageException("Unparseable record: " + e.getMessage(), e);
        }
        if (event == null) {
            throw new PoisonMessageException("Null record value", null);
        }
        Set<ConstraintViolation<PaymentWebhookEvent>> violations = validator.validate(event);
        if (!violations.isEmpty()) {
            String details = violations.stream()
                    .map(v -> v.getPropertyPath() + " " + v.getMessage())
                    .sorted()
                    .collect(Collectors.joining(", "));
            throw new PoisonMessageException("Invalid event: " + details, null);
        }
        return event;
    }
}
