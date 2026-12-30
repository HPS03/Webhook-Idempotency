package io.github.hps03.webhook.e2e;

import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

import static io.github.hps03.webhook.e2e.E2EClient.json;
import static io.github.hps03.webhook.e2e.E2EClient.queryLong;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Capstone: the mock gateway fires a fault-injected workload (delayed duplicates, reordering,
 * concurrent bursts) through the real pipeline. The final state must match what the gateway
 * says SHOULD have happened, with no order changed more often than its lifecycle allows.
 */
class ChaosSimulationE2EIT {

    @BeforeAll
    static void start() {
        E2EEnvironment.ensureStarted();
    }

    @Test
    @DisplayName("500 payments with 30% duplicates, 20% reordering, 10% concurrent bursts -> exact final state")
    void systemConvergesUnderFaultInjection() {
        Map<String, Long> before = statusCounts();

        var started = E2EClient.post(E2EEnvironment.gatewayUrl() + "/simulations", """
                {"payments":500,"duplicatePercent":30,"outOfOrderPercent":20,"concurrentDuplicatePercent":10,
                 "concurrentCopies":5,"refundPercent":40,"failurePercent":15,"maxRetryDelayMs":1000,"seed":2026}""",
                Map.of());
        assertThat(started.statusCode()).isEqualTo(202);
        String statusUrl = E2EEnvironment.gatewayUrl() + started.headers().firstValue("Location").orElseThrow();

        await().atMost(Duration.ofMinutes(2)).pollInterval(Duration.ofSeconds(1))
                .until(() -> json(E2EClient.get(statusUrl, Map.of())).get("state").asText().equals("COMPLETED"));
        JsonNode sim = json(E2EClient.get(statusUrl, Map.of()));
        assertThat(sim.get("delivery").get("deliveriesAccepted").asLong())
                .isEqualTo(sim.get("planned").get("totalDeliveries").asLong());
        assertThat(sim.get("planned").get("delayedDuplicates").asLong()).isPositive();
        assertThat(sim.get("planned").get("concurrentBursts").asLong()).isPositive();
        assertThat(sim.get("planned").get("reorderedPayments").asLong()).isPositive();

        Map<String, Long> expected = new HashMap<>();
        sim.get("expectedFinalStates").fields().forEachRemaining(e -> expected.put(e.getKey(), e.getValue().asLong()));

        // Converged: every expected order reached its final state (deltas vs. before this test).
        await().atMost(Duration.ofMinutes(2)).pollInterval(Duration.ofSeconds(1)).untilAsserted(() -> {
            Map<String, Long> now = statusCounts();
            for (var e : expected.entrySet()) {
                assertThat(now.getOrDefault(e.getKey(), 0L) - before.getOrDefault(e.getKey(), 0L))
                        .as("orders in state %s", e.getKey()).isEqualTo(e.getValue());
            }
        });

        // The core guarantee, checked over ALL orders in the database: no order was updated more
        // times than the number of transitions needed to reach its state.
        assertThat(queryLong("""
                SELECT count(*) FROM orders WHERE version <> CASE status
                    WHEN 'PAID' THEN 1 WHEN 'FAILED' THEN 1 WHEN 'REFUND_PENDING' THEN 2 WHEN 'REFUNDED' THEN 3 ELSE 0 END
                """)).isZero();
        // Every transition produced exactly one outbox event.
        assertThat(queryLong("SELECT count(*) FROM outbox_events"))
                .isEqualTo(queryLong("SELECT coalesce(sum(version), 0) FROM orders"));
        assertThat(queryLong("SELECT count(*) FROM parked_events")).isZero();
    }

    private static Map<String, Long> statusCounts() {
        JsonNode stats = json(E2EClient.get(E2EEnvironment.processorUrl() + "/orders/stats", Map.of()));
        Map<String, Long> counts = new HashMap<>();
        stats.get("ordersByStatus").fields().forEachRemaining(e -> counts.put(e.getKey(), e.getValue().asLong()));
        return counts;
    }
}
