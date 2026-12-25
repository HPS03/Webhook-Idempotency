package io.github.hps03.webhook.gateway.api.dto;

import io.github.hps03.webhook.gateway.delivery.DeliveryStats;
import io.github.hps03.webhook.gateway.simulation.SimulationRun;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;

public record SimulationStatusResponse(
        String id,
        SimulationRun.State state,
        String error,
        Instant startedAt,
        Instant finishedAt,
        Long durationMs,
        int payments,
        Long seed,
        FaultConfig faults,
        Planned planned,
        Map<String, Long> expectedFinalStates,
        DeliveryStats.Snapshot delivery
) {

    public record FaultConfig(int duplicatePercent, int outOfOrderPercent, int concurrentDuplicatePercent,
                              int concurrentCopies, long maxRetryDelayMs) {
    }

    /** What the planner decided to do (fault injection actually applied). */
    public record Planned(long uniqueEvents, long totalDeliveries, long delayedDuplicates,
                          long concurrentBursts, long reorderedPayments) {
    }

    public static SimulationStatusResponse from(SimulationRun run, Planned planned, Map<String, Long> expected) {
        var f = run.faults();
        Instant end = run.finishedAt();
        return new SimulationStatusResponse(
                run.id(), run.state(), run.error(), run.startedAt(), end,
                Duration.between(run.startedAt(), end != null ? end : Instant.now()).toMillis(),
                run.payments(), run.seed(),
                new FaultConfig(f.duplicatePercent(), f.outOfOrderPercent(), f.concurrentDuplicatePercent(),
                        f.concurrentCopies(), f.maxRetryDelay().toMillis()),
                planned, expected, run.stats().snapshot());
    }
}
