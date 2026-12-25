package io.github.hps03.webhook.gateway.delivery;

import io.github.hps03.webhook.common.event.PaymentWebhookEvent;
import io.github.hps03.webhook.gateway.config.GatewayProperties.Faults;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.random.RandomGenerator;

/**
 * Turns a correct event sequence into a faulty delivery plan.
 *
 * <p>A pure function of (events, faults, random): no I/O and no clock. With a seeded random
 * the same plan comes out every time, which makes the fault injection itself unit-testable
 * and simulation runs reproducible.
 *
 * <p>Faults modelled, all of which real gateways produce:
 * <ul>
 *   <li><b>Out-of-order:</b> two adjacent events of a payment swap places, e.g. REFUND_INITIATED
 *       arrives before PAYMENT_SUCCESS. Delivery is parallel and retried independently, so
 *       real gateways do not guarantee ordering.</li>
 *   <li><b>Delayed duplicate:</b> the gateway's request timed out on its side (but we did get
 *       it), so it retries seconds later, possibly after newer events were already sent.</li>
 *   <li><b>Concurrent burst:</b> several identical requests arrive at the same instant (gateway
 *       retry overlapping a slow original, or multiple gateway workers). This is the case that
 *       defeats naive "SELECT then INSERT" dedup and needs atomic SETNX / locks / unique keys.</li>
 * </ul>
 */
@Component
public class DeliveryPlanner {

    public DeliveryPlan plan(List<PaymentWebhookEvent> lifecycle, Faults faults, RandomGenerator random) {
        List<PaymentWebhookEvent> order = new ArrayList<>(lifecycle);

        boolean reordered = false;
        if (order.size() > 1 && roll(random, faults.outOfOrderPercent())) {
            int i = random.nextInt(order.size() - 1);
            Collections.swap(order, i, i + 1);
            reordered = true;
        }

        List<PlannedDelivery> steps = new ArrayList<>();
        for (PaymentWebhookEvent event : order) {
            if (roll(random, faults.concurrentDuplicatePercent())) {
                steps.add(PlannedDelivery.burst(event, faults.concurrentCopies()));
            } else {
                steps.add(PlannedDelivery.single(event));
            }
            if (roll(random, faults.duplicatePercent())) {
                long maxMs = faults.maxRetryDelay().toMillis();
                steps.add(PlannedDelivery.delayedDuplicate(event, Duration.ofMillis(random.nextLong(maxMs + 1))));
            }
        }
        return new DeliveryPlan(steps, reordered);
    }

    private static boolean roll(RandomGenerator random, int percent) {
        return percent > 0 && random.nextInt(100) < percent;
    }
}
