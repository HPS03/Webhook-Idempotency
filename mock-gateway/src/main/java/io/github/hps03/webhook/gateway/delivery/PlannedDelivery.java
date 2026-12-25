package io.github.hps03.webhook.gateway.delivery;

import io.github.hps03.webhook.common.event.PaymentWebhookEvent;

import java.time.Duration;

/** One step of a delivery plan. */
public record PlannedDelivery(PaymentWebhookEvent event, Kind kind, int copies, Duration delay) {

    public enum Kind {
        /** Normal, single delivery, in plan order. */
        SINGLE,
        /** {@code copies} identical requests released at the same instant (race condition test). */
        CONCURRENT_BURST,
        /** Re-delivery fired in the background after {@code delay}; may land after later events. */
        DELAYED_DUPLICATE
    }

    public static PlannedDelivery single(PaymentWebhookEvent event) {
        return new PlannedDelivery(event, Kind.SINGLE, 1, Duration.ZERO);
    }

    public static PlannedDelivery burst(PaymentWebhookEvent event, int copies) {
        return new PlannedDelivery(event, Kind.CONCURRENT_BURST, copies, Duration.ZERO);
    }

    public static PlannedDelivery delayedDuplicate(PaymentWebhookEvent event, Duration delay) {
        return new PlannedDelivery(event, Kind.DELAYED_DUPLICATE, 1, delay);
    }
}
