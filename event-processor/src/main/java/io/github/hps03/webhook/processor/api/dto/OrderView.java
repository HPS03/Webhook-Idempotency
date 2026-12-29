package io.github.hps03.webhook.processor.api.dto;

import io.github.hps03.webhook.processor.domain.OrderStatus;

import java.time.Instant;
import java.util.List;

/** Read model: an order with the events that touched it. Entities never leave the service layer. */
public record OrderView(
        String orderId,
        String paymentId,
        OrderStatus status,
        long amountMinor,
        String currency,
        long version,
        Instant createdAt,
        Instant updatedAt,
        List<ProcessedEventView> processedEvents,
        List<ParkedEventView> parkedEvents
) {
    public record ProcessedEventView(String eventId, String eventType, Instant processedAt) {
    }

    public record ParkedEventView(String eventId, String eventType, String reason, int attempts, Instant nextAttemptAt) {
    }
}
