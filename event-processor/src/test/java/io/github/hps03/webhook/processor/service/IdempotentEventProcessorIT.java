package io.github.hps03.webhook.processor.service;

import io.github.hps03.webhook.common.event.PaymentWebhookEvent;
import io.github.hps03.webhook.processor.exception.InvalidTransitionException;
import io.github.hps03.webhook.processor.support.AbstractProcessorIT;
import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.Test;
import org.redisson.client.codec.StringCodec;
import org.springframework.beans.factory.annotation.Autowired;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.Function;
import java.util.stream.Collectors;

import static io.github.hps03.webhook.common.event.EventType.PAYMENT_FAILED;
import static io.github.hps03.webhook.common.event.EventType.PAYMENT_SUCCESS;
import static io.github.hps03.webhook.common.event.EventType.REFUND_COMPLETED;
import static io.github.hps03.webhook.common.event.EventType.REFUND_INITIATED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The three idempotency layers and the state machine, against real Postgres and Redis. */
class IdempotentEventProcessorIT extends AbstractProcessorIT {

    @Autowired IdempotentEventProcessor processor;
    @Autowired OrderEventApplier applier;
    @Autowired ParkedEventSweeper sweeper;
    @Autowired MeterRegistry meterRegistry;

    // ------------------------------------------------------------------ duplicates

    @Test
    void sameEventTenTimesSequentiallyUpdatesTheOrderExactlyOnce() {
        String paymentId = newPaymentId();
        PaymentWebhookEvent event = event(PAYMENT_SUCCESS, paymentId);
        double redisBlockedBefore = duplicatesBlocked("redis");

        List<ProcessingOutcome> outcomes = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            outcomes.add(processor.process(event));
        }

        assertThat(outcomes).containsOnlyOnce(ProcessingOutcome.APPLIED);
        assertThat(Collections.frequency(outcomes, ProcessingOutcome.DUPLICATE)).isEqualTo(9);
        assertThat(status(paymentId)).isEqualTo("PAID");
        assertThat(version(paymentId)).isEqualTo(1);
        assertThat(count("processed_events")).isEqualTo(1);
        assertThat(duplicatesBlocked("redis") - redisBlockedBefore).isEqualTo(9);
    }

    @Test
    void sameEventFiftyTimesConcurrentlyUpdatesTheOrderExactlyOnce() throws Exception {
        String paymentId = newPaymentId();
        PaymentWebhookEvent event = event(PAYMENT_SUCCESS, paymentId);

        List<ProcessingOutcome> outcomes = runConcurrently(50, i -> processor.process(event));

        assertThat(outcomes).containsOnlyOnce(ProcessingOutcome.APPLIED);
        assertThat(version(paymentId)).isEqualTo(1);
        assertThat(count("processed_events")).isEqualTo(1);
    }

    @Test
    void databaseLayerAloneSurvivesFiftyConcurrentDuplicates() throws Exception {
        // Calls Layer 3 directly: no Redis dedup, no Redis lock. Proves correctness does not
        // depend on Redis; the unique key + row lock are enough.
        String paymentId = newPaymentId();
        PaymentWebhookEvent event = event(PAYMENT_SUCCESS, paymentId);

        List<ProcessingOutcome> outcomes = runConcurrently(50, i -> applier.apply(event));

        assertThat(outcomes).containsOnlyOnce(ProcessingOutcome.APPLIED);
        assertThat(outcomes).filteredOn(o -> o != ProcessingOutcome.APPLIED).containsOnly(ProcessingOutcome.DUPLICATE);
        assertThat(version(paymentId)).isEqualTo(1);
        assertThat(count("processed_events")).isEqualTo(1);
        assertThat(count("orders")).isEqualTo(1);
    }

    @Test
    void redisFlushedInTheMiddleDatabaseStillBlocksTheDuplicate() {
        String paymentId = newPaymentId();
        PaymentWebhookEvent event = event(PAYMENT_SUCCESS, paymentId);
        double dbBlockedBefore = duplicatesBlocked("db");

        assertThat(processor.process(event)).isEqualTo(ProcessingOutcome.APPLIED);
        redisson.getKeys().flushall();     // Layer 1 loses its memory
        assertThat(processor.process(event)).isEqualTo(ProcessingOutcome.DUPLICATE);

        assertThat(version(paymentId)).isEqualTo(1);
        assertThat(duplicatesBlocked("db") - dbBlockedBefore).isEqualTo(1);
    }

    @Test
    void differentEventIdForAnAlreadyAppliedTransitionIsStaleNotAppliedTwice() {
        String paymentId = newPaymentId();
        processor.process(event(PAYMENT_SUCCESS, paymentId));

        assertThat(processor.process(event(PAYMENT_SUCCESS, paymentId))).isEqualTo(ProcessingOutcome.STALE);
        assertThat(version(paymentId)).isEqualTo(1);
        assertThat(count("processed_events")).isEqualTo(2);
    }

    // ------------------------------------------------------------------ ordering

    @Test
    void refundBeforePaymentIsParkedThenAppliedWhenThePaymentArrives() {
        String paymentId = newPaymentId();

        assertThat(processor.process(event(REFUND_INITIATED, paymentId))).isEqualTo(ProcessingOutcome.PARKED);
        assertThat(status(paymentId)).isEqualTo("CREATED");
        assertThat(count("parked_events")).isEqualTo(1);

        assertThat(processor.process(event(PAYMENT_SUCCESS, paymentId))).isEqualTo(ProcessingOutcome.APPLIED);
        assertThat(status(paymentId)).isEqualTo("REFUND_PENDING");   // the parked refund was drained
        assertThat(count("parked_events")).isZero();

        processor.process(event(REFUND_COMPLETED, paymentId));
        assertThat(status(paymentId)).isEqualTo("REFUNDED");
        assertThat(version(paymentId)).isEqualTo(3);
    }

    @Test
    void fullyReversedLifecycleEndsRefunded() {
        String paymentId = newPaymentId();

        processor.process(event(REFUND_COMPLETED, paymentId));
        processor.process(event(REFUND_INITIATED, paymentId));
        assertThat(count("parked_events")).isEqualTo(2);

        processor.process(event(PAYMENT_SUCCESS, paymentId));

        assertThat(status(paymentId)).isEqualTo("REFUNDED");
        assertThat(version(paymentId)).isEqualTo(3);
        assertThat(count("processed_events")).isEqualTo(3);
        assertThat(count("parked_events")).isZero();
    }

    @Test
    void duplicatesOfAParkedEventDoNotParkItTwice() {
        String paymentId = newPaymentId();
        PaymentWebhookEvent refund = event(REFUND_INITIATED, paymentId);
        processor.process(refund);
        redisson.getKeys().flushall();
        processor.process(refund);

        assertThat(count("parked_events")).isEqualTo(1);
    }

    @Test
    void sweeperAppliesAParkedEventWhosePredecessorWasCommittedWithoutADrain() {
        String paymentId = newPaymentId();
        processor.process(event(REFUND_INITIATED, paymentId));
        // Simulate a crash right after PAYMENT_SUCCESS committed but before the drain ran.
        jdbc.update("UPDATE orders SET status = 'PAID' WHERE payment_id = ?", paymentId);
        jdbc.update("UPDATE parked_events SET next_attempt_at = now() - interval '1 second'");

        sweeper.sweep();

        assertThat(status(paymentId)).isEqualTo("REFUND_PENDING");
        assertThat(count("parked_events")).isZero();
    }

    @Test
    void manyCopiesOfAllEventsForOnePaymentInParallelConvergeToTheRightState() throws Exception {
        String paymentId = newPaymentId();
        List<PaymentWebhookEvent> lifecycle = List.of(
                event(PAYMENT_SUCCESS, paymentId), event(REFUND_INITIATED, paymentId), event(REFUND_COMPLETED, paymentId));

        // 3 events x 10 copies, all released at once, in no particular order.
        List<ProcessingOutcome> outcomes = runConcurrently(30, i -> processor.process(lifecycle.get(i % 3)));

        Map<ProcessingOutcome, Long> byOutcome = outcomes.stream()
                .collect(Collectors.groupingBy(Function.identity(), Collectors.counting()));
        assertThat(byOutcome.get(ProcessingOutcome.DUPLICATE)).isEqualTo(27);
        assertThat(status(paymentId)).isEqualTo("REFUNDED");
        assertThat(version(paymentId)).isEqualTo(3);
        assertThat(count("processed_events")).isEqualTo(3);
        assertThat(count("parked_events")).isZero();
    }

    // ------------------------------------------------------------------ failures

    @Test
    void workerCrashAfterRedisClaimBeforeDbCommitDoesNotLoseTheEvent() {
        // A worker claimed the event in Redis, then was killed (kill -9 / OOM) before its DB
        // transaction committed: the claim is left behind, nothing was applied, the offset was not
        // committed, and Kafka redelivers. The redelivery must be applied, not dropped as a duplicate.
        String paymentId = newPaymentId();
        PaymentWebhookEvent event = event(PAYMENT_SUCCESS, paymentId);
        redisson.getBucket("event:" + event.eventId(), StringCodec.INSTANCE)
                .set("PROCESSING", java.time.Duration.ofSeconds(60));

        assertThat(processor.process(event)).isEqualTo(ProcessingOutcome.APPLIED);
        assertThat(status(paymentId)).isEqualTo("PAID");
        assertThat(redisson.getBucket("event:" + event.eventId(), StringCodec.INSTANCE).get()).isEqualTo("DONE");
    }

    @Test
    void completedEventIsBlockedByRedisWithoutTouchingTheDatabase() {
        String paymentId = newPaymentId();
        PaymentWebhookEvent event = event(PAYMENT_SUCCESS, paymentId);
        redisson.getBucket("event:" + event.eventId(), StringCodec.INSTANCE)
                .set("DONE", java.time.Duration.ofSeconds(60));

        assertThat(processor.process(event)).isEqualTo(ProcessingOutcome.DUPLICATE);
        assertThat(count("orders")).isZero();
        assertThat(count("processed_events")).isZero();
    }

    @Test
    void invalidTransitionFailsAndReleasesTheRedisKeySoARetryCanReprocess() {
        String paymentId = newPaymentId();
        processor.process(event(PAYMENT_SUCCESS, paymentId));
        PaymentWebhookEvent contradicting = event(PAYMENT_FAILED, paymentId);

        assertThatThrownBy(() -> processor.process(contradicting)).isInstanceOf(InvalidTransitionException.class);

        assertThat(redisson.getBucket("event:" + contradicting.eventId()).isExists()).isFalse();
        assertThat(status(paymentId)).isEqualTo("PAID");
        assertThat(count("processed_events")).isEqualTo(1);   // rolled back: no trace of the failed event
    }

    // ------------------------------------------------------------------ helpers

    private <T> List<T> runConcurrently(int threads, Function<Integer, T> task) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            CountDownLatch startGate = new CountDownLatch(1);
            List<Future<T>> futures = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                int n = i;
                Callable<T> c = () -> {
                    startGate.await();
                    return task.apply(n);
                };
                futures.add(pool.submit(c));
            }
            startGate.countDown();   // release all threads at the same instant
            List<T> results = new ArrayList<>();
            for (Future<T> f : futures) {
                results.add(f.get());
            }
            return results;
        } finally {
            pool.shutdownNow();
        }
    }

    private double duplicatesBlocked(String layer) {
        var counter = meterRegistry.find("duplicates.blocked").tag("layer", layer).counter();
        return counter == null ? 0 : counter.count();
    }

}
