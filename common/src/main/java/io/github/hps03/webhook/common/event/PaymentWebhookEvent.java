package io.github.hps03.webhook.common.event;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.PositiveOrZero;
import jakarta.validation.constraints.Size;

import java.time.Instant;

/**
 * The webhook payload, shared by all three services.
 *
 * <p>Key design points:
 * <ul>
 *   <li>{@code eventId} is assigned by the gateway and is identical across every redelivery
 *       of the same event. It is the idempotency key: all three dedup layers key on it.</li>
 *   <li>{@code paymentId} is the Kafka partition key and the lock key. Events for one payment
 *       stay in order on one partition and are never processed in parallel.</li>
 *   <li>Money is stored as a {@code long} in minor units (paise/cents), never as a double,
 *       to avoid floating-point rounding errors.</li>
 *   <li>Unknown JSON fields are ignored, so the gateway can add fields without breaking us
 *       (forward compatibility).</li>
 * </ul>
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record PaymentWebhookEvent(
        @NotBlank @Size(max = 64) String eventId,
        @NotNull EventType eventType,
        @NotBlank @Size(max = 64) String paymentId,
        @NotBlank @Size(max = 64) String orderId,
        @NotNull @PositiveOrZero Long amountMinor,
        @NotBlank @Pattern(regexp = "^[A-Z]{3}$", message = "must be an ISO-4217 code, e.g. INR") String currency,
        @NotNull Instant occurredAt
) {
}
