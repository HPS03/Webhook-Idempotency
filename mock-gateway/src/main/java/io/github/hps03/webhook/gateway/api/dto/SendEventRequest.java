package io.github.hps03.webhook.gateway.api.dto;

import io.github.hps03.webhook.common.event.EventType;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.PositiveOrZero;
import jakarta.validation.constraints.Size;

import java.util.UUID;

/**
 * POST /deliveries body: send one hand-crafted event, for demos and manual testing.
 * Examples: the same eventId 50 times concurrently, a refund for a payment that is not paid
 * yet, or a request with a bad signature.
 */
public record SendEventRequest(
        @NotNull EventType eventType,
        @Size(max = 64) String eventId,
        @Size(max = 64) String paymentId,
        @Size(max = 64) String orderId,
        @PositiveOrZero Long amountMinor,
        @Min(1) @Max(200) Integer copies,
        Boolean concurrent,
        Boolean invalidSignature
) {
    public String eventIdOrDefault() { return eventId != null ? eventId : "evt_" + UUID.randomUUID(); }
    public String paymentIdOrDefault() { return paymentId != null ? paymentId : "pay_" + UUID.randomUUID(); }
    public String orderIdOrDefault() { return orderId != null ? orderId : "ord_" + paymentIdOrDefault(); }
    public long amountMinorOrDefault() { return amountMinor != null ? amountMinor : 49_900L; }
    public int copiesOrDefault() { return copies != null ? copies : 1; }
    public boolean isConcurrent() { return Boolean.TRUE.equals(concurrent); }
    public boolean isInvalidSignature() { return Boolean.TRUE.equals(invalidSignature); }
}
