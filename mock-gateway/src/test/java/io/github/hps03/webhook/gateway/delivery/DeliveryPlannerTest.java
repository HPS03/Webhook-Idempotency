package io.github.hps03.webhook.gateway.delivery;

import io.github.hps03.webhook.common.event.EventType;
import io.github.hps03.webhook.common.event.PaymentWebhookEvent;
import io.github.hps03.webhook.gateway.config.GatewayProperties.Faults;
import io.github.hps03.webhook.gateway.delivery.PlannedDelivery.Kind;
import io.github.hps03.webhook.gateway.scenario.PaymentScenarioGenerator;
import io.github.hps03.webhook.gateway.scenario.PaymentScenarioGenerator.Lifecycle;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.SplittableRandom;

import static org.assertj.core.api.Assertions.assertThat;

class DeliveryPlannerTest {

    private final DeliveryPlanner planner = new DeliveryPlanner();
    private final PaymentScenarioGenerator generator = new PaymentScenarioGenerator();
    private final List<PaymentWebhookEvent> refunded = generator.lifecycle(Lifecycle.REFUNDED, 1000);

    @Test
    void noFaultsMeansEachEventOnceInOrder() {
        DeliveryPlan plan = planner.plan(refunded, faults(0, 0, 0), new SplittableRandom(1));

        assertThat(plan.reordered()).isFalse();
        assertThat(plan.steps()).extracting(PlannedDelivery::kind).containsOnly(Kind.SINGLE);
        assertThat(plan.steps()).extracting(s -> s.event().eventType())
                .containsExactly(EventType.PAYMENT_SUCCESS, EventType.REFUND_INITIATED, EventType.REFUND_COMPLETED);
        assertThat(plan.totalDeliveries()).isEqualTo(3);
    }

    @Test
    void fullDuplicationAddsADelayedCopyOfEveryEventWithTheSameEventId() {
        DeliveryPlan plan = planner.plan(refunded, faults(100, 0, 0), new SplittableRandom(1));

        List<PlannedDelivery> dups = plan.steps().stream().filter(s -> s.kind() == Kind.DELAYED_DUPLICATE).toList();
        assertThat(dups).hasSize(3);
        assertThat(dups).extracting(s -> s.event().eventId())
                .containsExactlyElementsOf(refunded.stream().map(PaymentWebhookEvent::eventId).toList());
        assertThat(dups).allSatisfy(d -> assertThat(d.delay()).isBetween(Duration.ZERO, Duration.ofSeconds(2)));
        assertThat(plan.totalDeliveries()).isEqualTo(6);
    }

    @Test
    void reorderingSwapsTwoAdjacentEventsButKeepsAllOfThem() {
        DeliveryPlan plan = planner.plan(refunded, faults(0, 100, 0), new SplittableRandom(7));

        assertThat(plan.reordered()).isTrue();
        List<PaymentWebhookEvent> sent = plan.steps().stream().map(PlannedDelivery::event).toList();
        assertThat(sent).containsExactlyInAnyOrderElementsOf(refunded).isNotEqualTo(refunded);
    }

    @Test
    void singleEventLifecycleIsNeverReordered() {
        List<PaymentWebhookEvent> paid = generator.lifecycle(Lifecycle.PAID, 1000);
        assertThat(planner.plan(paid, faults(0, 100, 0), new SplittableRandom(1)).reordered()).isFalse();
    }

    @Test
    void concurrentBurstsSendTheConfiguredNumberOfCopies() {
        DeliveryPlan plan = planner.plan(refunded, faults(0, 0, 100), new SplittableRandom(1));

        assertThat(plan.steps()).allSatisfy(s -> {
            assertThat(s.kind()).isEqualTo(Kind.CONCURRENT_BURST);
            assertThat(s.copies()).isEqualTo(5);
        });
        assertThat(plan.totalDeliveries()).isEqualTo(15);
    }

    @Test
    void sameSeedGivesTheSamePlan() {
        Faults mixed = faults(30, 50, 20);
        DeliveryPlan a = planner.plan(refunded, mixed, new SplittableRandom(42));
        DeliveryPlan b = planner.plan(refunded, mixed, new SplittableRandom(42));
        assertThat(a).isEqualTo(b);
    }

    @Test
    void duplicateRateIsRoughlyTheConfiguredPercentage() {
        SplittableRandom random = new SplittableRandom(3);
        int events = 0;
        int dups = 0;
        for (int i = 0; i < 5_000; i++) {
            DeliveryPlan plan = planner.plan(generator.lifecycle(Lifecycle.PAID, 1), faults(30, 0, 0), random);
            events++;
            dups += (int) plan.steps().stream().filter(s -> s.kind() == Kind.DELAYED_DUPLICATE).count();
        }
        assertThat(dups / (double) events).isBetween(0.27, 0.33);
    }

    private static Faults faults(int duplicatePct, int outOfOrderPct, int concurrentPct) {
        return new Faults(duplicatePct, outOfOrderPct, concurrentPct, 5, Duration.ofSeconds(2));
    }
}
