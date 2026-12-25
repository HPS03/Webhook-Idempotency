package io.github.hps03.webhook.gateway.delivery;

import java.util.List;

/** Ordered delivery steps for ONE payment, plus whether its events were shuffled. */
public record DeliveryPlan(List<PlannedDelivery> steps, boolean reordered) {

    public DeliveryPlan {
        steps = List.copyOf(steps);
    }

    /** Total HTTP deliveries this plan will make (ignoring retries). */
    public int totalDeliveries() {
        return steps.stream().mapToInt(PlannedDelivery::copies).sum();
    }
}
