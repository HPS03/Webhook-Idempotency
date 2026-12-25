package io.github.hps03.webhook.gateway.scenario;

import io.github.hps03.webhook.common.event.EventType;
import io.github.hps03.webhook.common.event.PaymentWebhookEvent;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.random.RandomGenerator;

/**
 * Generates realistic payment lifecycles, i.e. the CORRECT event sequence per payment.
 * Faults (duplicates, reordering) are applied later by the planner, so "what should happen"
 * and "how delivery goes wrong" stay separate.
 */
@Component
public class PaymentScenarioGenerator {

    public enum Lifecycle {
        /** PAYMENT_SUCCESS                                       -> final state PAID */
        PAID,
        /** PAYMENT_FAILED                                        -> final state FAILED */
        FAILED,
        /** PAYMENT_SUCCESS, REFUND_INITIATED, REFUND_COMPLETED   -> final state REFUNDED */
        REFUNDED
    }

    /** Picks a lifecycle per payment using the given mix percentages. */
    public List<List<PaymentWebhookEvent>> generate(int payments, int refundPercent, int failurePercent,
                                                    RandomGenerator random) {
        List<List<PaymentWebhookEvent>> result = new ArrayList<>(payments);
        for (int i = 0; i < payments; i++) {
            int roll = random.nextInt(100);
            Lifecycle lifecycle = roll < failurePercent ? Lifecycle.FAILED
                    : roll < failurePercent + refundPercent ? Lifecycle.REFUNDED
                    : Lifecycle.PAID;
            result.add(lifecycle(lifecycle, random.nextLong(100, 1_000_000)));
        }
        return result;
    }

    public List<PaymentWebhookEvent> lifecycle(Lifecycle lifecycle, long amountMinor) {
        String paymentId = "pay_" + shortId();
        String orderId = "ord_" + shortId();
        Instant t0 = Instant.now();
        List<EventType> types = switch (lifecycle) {
            case PAID -> List.of(EventType.PAYMENT_SUCCESS);
            case FAILED -> List.of(EventType.PAYMENT_FAILED);
            case REFUNDED -> List.of(EventType.PAYMENT_SUCCESS, EventType.REFUND_INITIATED, EventType.REFUND_COMPLETED);
        };
        List<PaymentWebhookEvent> events = new ArrayList<>(types.size());
        for (int i = 0; i < types.size(); i++) {
            events.add(event(types.get(i), paymentId, orderId, amountMinor, t0.plusSeconds(i)));
        }
        return events;
    }

    public PaymentWebhookEvent event(EventType type, String paymentId, String orderId, long amountMinor, Instant occurredAt) {
        // The eventId is minted ONCE here. Every redelivery of this event (retry, duplicate,
        // burst copy) reuses it; that is what lets the receiver recognise duplicates.
        return new PaymentWebhookEvent("evt_" + UUID.randomUUID(), type, paymentId, orderId, amountMinor, "INR", occurredAt);
    }

    private static String shortId() {
        return UUID.randomUUID().toString().replace("-", "").substring(0, 20);
    }
}
