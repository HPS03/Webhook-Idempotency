package io.github.hps03.webhook.processor.service;

import io.github.hps03.webhook.common.event.PaymentWebhookEvent;
import io.github.hps03.webhook.processor.config.ProcessorProperties;
import io.github.hps03.webhook.processor.entity.ParkedEvent;
import io.github.hps03.webhook.processor.exception.InconsistentEventException;
import io.github.hps03.webhook.processor.exception.InvalidTransitionException;
import io.github.hps03.webhook.processor.idempotency.PaymentLockManager;
import io.github.hps03.webhook.processor.idempotency.RedisDeduplicator;
import io.github.hps03.webhook.processor.metrics.IdempotencyMetrics;
import io.github.hps03.webhook.processor.repository.ParkedEventRepository;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.List;

/**
 * Orchestrates the three idempotency layers for one event:
 * <pre>
 *   L1  Redis claim/DONE     cheap: drops most duplicates in about 1 ms
 *   L2  Redisson lock        serialises work per payment across threads and instances
 *   L3  DB transaction       unique event_id + row lock: the actual guarantee
 * </pre>
 * Not @Transactional itself: the transaction must start AFTER the lock is taken and commit
 * BEFORE it is released. Otherwise a second worker could take the lock and read state that
 * the first has not committed yet.
 */
@Service
public class IdempotentEventProcessor {

    private static final Logger log = LoggerFactory.getLogger(IdempotentEventProcessor.class);

    private final RedisDeduplicator deduplicator;
    private final PaymentLockManager lockManager;
    private final OrderEventApplier applier;
    private final ParkedEventRepository parkedEvents;
    private final IdempotencyMetrics metrics;
    private final ProcessorProperties properties;

    public IdempotentEventProcessor(RedisDeduplicator deduplicator, PaymentLockManager lockManager,
                                    OrderEventApplier applier, ParkedEventRepository parkedEvents,
                                    IdempotencyMetrics metrics, ProcessorProperties properties) {
        this.deduplicator = deduplicator;
        this.lockManager = lockManager;
        this.applier = applier;
        this.parkedEvents = parkedEvents;
        this.metrics = metrics;
        this.properties = properties;
    }

    /**
     * @return the outcome; any outcome means the offset can be committed
     * @throws RuntimeException processing failed, so the offset must NOT be committed (Kafka retries)
     */
    public ProcessingOutcome process(PaymentWebhookEvent event) {
        Timer.Sample latency = Timer.start();
        try {
            // ---- Layer 1: only a DONE key short-circuits (see RedisDeduplicator for why).
            RedisDeduplicator.Claim claim = deduplicator.tryClaim(event.eventId());
            if (claim == RedisDeduplicator.Claim.DONE) {
                return redisDuplicate(event);
            }

            ProcessingOutcome outcome;
            try {
                // ---- Layer 2 + Layer 3
                outcome = lockManager.withPaymentLock(event.paymentId(), () -> {
                    // Another copy owned the event and we waited for its lock: if it finished,
                    // stop here without touching the database.
                    if (claim != RedisDeduplicator.Claim.CLAIMED && deduplicator.isDone(event.eventId())) {
                        return null;
                    }
                    return applyAndMarkDone(event);
                });
            } catch (RuntimeException e) {
                // Failed after we claimed: delete our claim so the Kafka retry is a first attempt.
                // Not someone else's claim, though. (Even a leftover claim is safe now: PROCESSING
                // never short-circuits.)
                if (claim == RedisDeduplicator.Claim.CLAIMED) {
                    deduplicator.release(event.eventId());
                }
                throw e;
            }

            if (outcome == null) {
                return redisDuplicate(event);
            }
            if (outcome == ProcessingOutcome.DUPLICATE) {
                metrics.duplicateBlocked("db");
            }
            metrics.processed(outcome);
            return outcome;
        } finally {
            latency.stop(metrics.processingLatency());
        }
    }

    /**
     * Replay path (DLQ admin endpoint): Layers 2 and 3 only, skipping the Redis check.
     * A replay must not trust the cache; Layer 3 decides from the source of truth, and replaying
     * something that was in fact processed stays a no-op.
     */
    public ProcessingOutcome replay(PaymentWebhookEvent event) {
        ProcessingOutcome outcome = lockManager.withPaymentLock(event.paymentId(), () -> applyAndMarkDone(event));
        if (outcome == ProcessingOutcome.DUPLICATE) {
            metrics.duplicateBlocked("db");
        }
        metrics.processed(outcome);
        return outcome;
    }

    /** Layer 3, then DONE in Redis, still under the payment lock so waiting copies see it. */
    private ProcessingOutcome applyAndMarkDone(PaymentWebhookEvent event) {
        ProcessingOutcome result = applier.apply(event);   // committed when this returns
        deduplicator.markDone(event.eventId());
        if (result == ProcessingOutcome.APPLIED) {
            // A new state may unblock events that arrived early.
            drainParked(event.paymentId());
        }
        return result;
    }

    private ProcessingOutcome redisDuplicate(PaymentWebhookEvent event) {
        metrics.duplicateBlocked("redis");
        metrics.processed(ProcessingOutcome.DUPLICATE);
        log.debug("Duplicate {} blocked by Redis", event.eventId());
        return ProcessingOutcome.DUPLICATE;
    }

    /** Used by the sweeper: re-try a payment's parked events under its lock. */
    public void retryParked(String paymentId) {
        lockManager.withPaymentLock(paymentId, () -> {
            drainParked(paymentId);
            return null;
        });
    }

    /**
     * Re-applies parked events until a pass makes no progress. Several passes are needed when
     * events arrived fully reversed: e.g. REFUND_COMPLETED and REFUND_INITIATED are parked, then
     * PAYMENT_SUCCESS unblocks REFUND_INITIATED, which in turn unblocks REFUND_COMPLETED.
     * A parked event failing here must not fail the event that triggered the drain (that one is
     * already committed), so failures are recorded on the parked row and left to the sweeper.
     * Events that can never succeed (invalid transition), or that used up their attempts, move
     * to the dead-letter table for a human.
     */
    private void drainParked(String paymentId) {
        boolean progress = true;
        while (progress) {
            progress = false;
            List<ParkedEvent> parked = parkedEvents.findByPaymentIdOrderByParkedAtAsc(paymentId);
            for (ParkedEvent p : parked) {
                if (p.getAttempts() >= properties.parking().maxAttempts()) {
                    applier.deadLetterParked(p, "ParkedTooLong",
                            "Gave up after " + p.getAttempts() + " attempts. Last reason: " + p.getReason());
                    metrics.deadLettered("parked");
                    log.warn("Parked event {} moved to dead letters after {} attempts", p.getEventId(), p.getAttempts());
                    continue;
                }
                try {
                    ProcessingOutcome outcome = applier.applyParked(p);
                    if (outcome != ProcessingOutcome.PARKED) {
                        metrics.processed(outcome);
                        progress |= outcome == ProcessingOutcome.APPLIED;
                        log.debug("Parked event {} resolved as {}", p.getEventId(), outcome);
                    }
                } catch (InvalidTransitionException | InconsistentEventException e) {
                    applier.deadLetterParked(p, e.getClass().getName(), e.getMessage());
                    metrics.deadLettered("parked");
                    log.warn("Parked event {} is invalid, moved to dead letters: {}", p.getEventId(), e.getMessage());
                } catch (RuntimeException e) {
                    log.warn("Parked event {} failed: {}", p.getEventId(), e.getMessage());
                    applier.recordParkedFailure(p, e.getMessage());
                }
            }
        }
    }
}
