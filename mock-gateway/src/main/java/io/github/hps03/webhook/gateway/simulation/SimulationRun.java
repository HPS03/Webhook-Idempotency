package io.github.hps03.webhook.gateway.simulation;

import io.github.hps03.webhook.gateway.api.dto.SimulationStatusResponse;
import io.github.hps03.webhook.gateway.config.GatewayProperties.Faults;
import io.github.hps03.webhook.gateway.delivery.DeliveryStats;

import java.time.Instant;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/** Mutable, thread-safe progress of one simulation. Exposed via GET /simulations/{id}. */
public class SimulationRun {

    public enum State { RUNNING, COMPLETED, FAILED }

    private final String id;
    private final int payments;
    private final Long seed;
    private final Faults faults;
    private final Instant startedAt = Instant.now();
    private final DeliveryStats stats = new DeliveryStats();

    final AtomicLong uniqueEvents = new AtomicLong();
    final AtomicLong plannedDeliveries = new AtomicLong();
    final AtomicLong delayedDuplicates = new AtomicLong();
    final AtomicLong concurrentBursts = new AtomicLong();
    final AtomicLong reorderedPayments = new AtomicLong();
    /** How many orders SHOULD end in each state. Phase 3+ checks the DB against this. */
    final Map<String, AtomicLong> expectedFinalStates = new ConcurrentHashMap<>();

    private volatile State state = State.RUNNING;
    private volatile Instant finishedAt;
    private volatile String error;

    SimulationRun(String id, int payments, Long seed, Faults faults) {
        this.id = id;
        this.payments = payments;
        this.seed = seed;
        this.faults = faults;
    }

    void complete() {
        finishedAt = Instant.now();
        state = State.COMPLETED;
    }

    void fail(Exception e) {
        error = e.toString();
        finishedAt = Instant.now();
        state = State.FAILED;
    }

    public String id() { return id; }
    public int payments() { return payments; }
    public Long seed() { return seed; }
    public Faults faults() { return faults; }
    public Instant startedAt() { return startedAt; }
    public Instant finishedAt() { return finishedAt; }
    public State state() { return state; }
    public String error() { return error; }
    public DeliveryStats stats() { return stats; }

    public SimulationStatusResponse toResponse() {
        var planned = new SimulationStatusResponse.Planned(uniqueEvents.get(), plannedDeliveries.get(),
                delayedDuplicates.get(), concurrentBursts.get(), reorderedPayments.get());
        Map<String, Long> expected = new TreeMap<>();
        expectedFinalStates.forEach((k, v) -> expected.put(k, v.get()));
        return SimulationStatusResponse.from(this, planned, expected);
    }
}
