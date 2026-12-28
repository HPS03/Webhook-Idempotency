package io.github.hps03.webhook.processor.outbox;

import java.time.Instant;
import java.util.UUID;

/**
 * Payload published to {@code order-events}. This is our contract with downstream services
 * (fulfilment, notifications, ledger).
 *
 * @param eventId         unique per message; consumers dedup on it (outbox delivery is at-least-once)
 * @param orderVersion    the order's version after the change; consumers drop any message with
 *                        a version <= what they already applied, which makes them immune to
 *                        reordering during outbox retries or multi-instance publishing
 * @param causedByEventId the gateway event that caused this change (traceability)
 */
public record OrderStatusChangedEvent(
        UUID eventId,
        String orderId,
        String paymentId,
        String previousStatus,
        String newStatus,
        long orderVersion,
        long amountMinor,
        String currency,
        String causedByEventId,
        Instant occurredAt
) {
}
