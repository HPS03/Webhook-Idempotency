package io.github.hps03.webhook.gateway.simulation;

import io.github.hps03.webhook.common.event.PaymentWebhookEvent;
import io.github.hps03.webhook.gateway.api.dto.SendEventRequest;
import io.github.hps03.webhook.gateway.api.dto.SimulationRequest;
import io.github.hps03.webhook.gateway.config.GatewayProperties;
import io.github.hps03.webhook.gateway.config.GatewayProperties.Faults;
import io.github.hps03.webhook.gateway.delivery.DeliveryPlan;
import io.github.hps03.webhook.gateway.delivery.DeliveryPlanner;
import io.github.hps03.webhook.gateway.delivery.DeliveryStats;
import io.github.hps03.webhook.gateway.delivery.PlannedDelivery;
import io.github.hps03.webhook.gateway.delivery.WebhookSender;
import io.github.hps03.webhook.gateway.scenario.PaymentScenarioGenerator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.SplittableRandom;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLong;
import java.util.random.RandomGenerator;

/**
 * Runs fault-injected webhook traffic against the ingestion API.
 *
 * <p>Execution model: payments run in parallel (one virtual thread each). Within a payment,
 * steps run in plan order, so a reordering chosen by the planner really reaches the receiver
 * in that order. Delayed duplicates run in the background, so they can overtake or trail
 * later events, as real retries do.
 */
@Service
public class SimulationService {

    private static final Logger log = LoggerFactory.getLogger(SimulationService.class);
    private static final int MAX_REMEMBERED_RUNS = 50;

    private final PaymentScenarioGenerator generator;
    private final DeliveryPlanner planner;
    private final WebhookSender sender;
    private final ExecutorService executor;
    private final GatewayProperties properties;
    private final Map<String, SimulationRun> runs = Collections.synchronizedMap(
            new LinkedHashMap<>(16, 0.75f, false) {
                @Override
                protected boolean removeEldestEntry(Map.Entry<String, SimulationRun> eldest) {
                    return size() > MAX_REMEMBERED_RUNS; // bounded: no memory leak from old runs
                }
            });

    public SimulationService(PaymentScenarioGenerator generator, DeliveryPlanner planner, WebhookSender sender,
                             ExecutorService deliveryExecutor, GatewayProperties properties) {
        this.generator = generator;
        this.planner = planner;
        this.sender = sender;
        this.executor = deliveryExecutor;
        this.properties = properties;
    }

    /** Starts a simulation in the background and returns immediately. */
    public SimulationRun start(SimulationRequest request) {
        Faults faults = request.faultsOr(properties.faults());
        String id = "sim_" + UUID.randomUUID().toString().substring(0, 8);
        SimulationRun run = new SimulationRun(id, request.payments(), request.seed(), faults);
        runs.put(id, run);

        // Seeded -> the same fault plan every run (reproducible bugs). Unseeded -> random.
        RandomGenerator random = request.seed() != null ? new SplittableRandom(request.seed()) : new SplittableRandom();
        executor.submit(() -> execute(run, request, random));
        return run;
    }

    public SimulationRun get(String id) {
        return Optional.ofNullable(runs.get(id)).orElseThrow(() -> new SimulationNotFoundException(id));
    }

    /** Sends one event (optionally many copies, optionally concurrently) and waits for the result. */
    public ManualDeliveryResult sendManual(SendEventRequest request) {
        PaymentWebhookEvent event = new PaymentWebhookEvent(
                request.eventIdOrDefault(), request.eventType(),
                request.paymentIdOrDefault(), request.orderIdOrDefault(),
                request.amountMinorOrDefault(), "INR", Instant.now());
        DeliveryStats stats = new DeliveryStats();
        int copies = request.copiesOrDefault();
        if (request.isConcurrent() && copies > 1) {
            deliverConcurrently(event, copies, request.isInvalidSignature(), stats);
        } else {
            for (int i = 0; i < copies; i++) {
                sender.deliver(event, request.isInvalidSignature(), stats);
            }
        }
        return new ManualDeliveryResult(event, stats.snapshot());
    }

    public record ManualDeliveryResult(PaymentWebhookEvent event, DeliveryStats.Snapshot stats) {
    }

    // ------------------------------------------------------------------------------ internals

    private void execute(SimulationRun run, SimulationRequest request, RandomGenerator random) {
        try {
            List<List<PaymentWebhookEvent>> lifecycles = generator.generate(
                    request.payments(), request.refundPercentOrDefault(), request.failurePercentOrDefault(), random);

            List<DeliveryPlan> plans = new ArrayList<>(lifecycles.size());
            for (List<PaymentWebhookEvent> lifecycle : lifecycles) {
                DeliveryPlan plan = planner.plan(lifecycle, run.faults(), random);
                plans.add(plan);
                recordPlan(run, lifecycle, plan);
            }
            log.info("Simulation {}: {} payments, {} unique events, {} planned deliveries",
                    run.id(), run.payments(), run.uniqueEvents.get(), run.plannedDeliveries.get());

            Queue<Future<?>> background = new ConcurrentLinkedQueue<>();
            List<Future<?>> paymentTasks = new ArrayList<>(plans.size());
            for (DeliveryPlan plan : plans) {
                paymentTasks.add(executor.submit(() -> runPlan(plan, run, background)));
            }
            awaitAll(paymentTasks);
            awaitAll(background); // all payment tasks are done, so no more background tasks get added
            run.complete();
            log.info("Simulation {} completed: {}", run.id(), run.stats().snapshot());
        } catch (Exception e) {
            log.error("Simulation {} failed", run.id(), e);
            run.fail(e);
        }
    }

    private void runPlan(DeliveryPlan plan, SimulationRun run, Queue<Future<?>> background) {
        for (PlannedDelivery step : plan.steps()) {
            switch (step.kind()) {
                case SINGLE -> sender.deliver(step.event(), false, run.stats());
                case CONCURRENT_BURST -> deliverConcurrently(step.event(), step.copies(), false, run.stats());
                case DELAYED_DUPLICATE -> background.add(executor.submit(() -> {
                    sleep(step.delay());
                    sender.deliver(step.event(), false, run.stats());
                }));
            }
        }
    }

    /**
     * Fires {@code copies} identical deliveries at the same instant. Each thread first waits on a
     * shared start gate (CountDownLatch), so all requests are released together instead of
     * trickling out as threads start. That maximises the chance of a real race at the receiver.
     */
    private void deliverConcurrently(PaymentWebhookEvent event, int copies, boolean invalidSignature, DeliveryStats stats) {
        CountDownLatch startGate = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>(copies);
        for (int i = 0; i < copies; i++) {
            futures.add(executor.submit(() -> {
                startGate.await();
                sender.deliver(event, invalidSignature, stats);
                return null;
            }));
        }
        startGate.countDown();
        awaitAll(futures);
    }

    private static void recordPlan(SimulationRun run, List<PaymentWebhookEvent> lifecycle, DeliveryPlan plan) {
        run.uniqueEvents.addAndGet(lifecycle.size());
        run.plannedDeliveries.addAndGet(plan.totalDeliveries());
        if (plan.reordered()) {
            run.reorderedPayments.incrementAndGet();
        }
        for (PlannedDelivery step : plan.steps()) {
            switch (step.kind()) {
                case DELAYED_DUPLICATE -> run.delayedDuplicates.incrementAndGet();
                case CONCURRENT_BURST -> run.concurrentBursts.incrementAndGet();
                case SINGLE -> { }
            }
        }
        String finalState = switch (lifecycle.getLast().eventType()) {
            case PAYMENT_SUCCESS -> "PAID";
            case PAYMENT_FAILED -> "FAILED";
            case REFUND_INITIATED -> "REFUND_PENDING";
            case REFUND_COMPLETED -> "REFUNDED";
        };
        run.expectedFinalStates.computeIfAbsent(finalState, k -> new AtomicLong()).incrementAndGet();
    }

    private static void awaitAll(Iterable<Future<?>> futures) {
        for (Future<?> f : futures) {
            try {
                f.get();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted", e);
            } catch (ExecutionException e) {
                throw new IllegalStateException("Delivery task failed", e.getCause());
            }
        }
    }

    private static void sleep(Duration d) {
        try {
            Thread.sleep(d);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
