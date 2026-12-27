package io.github.hps03.webhook.processor.idempotency;

import io.github.hps03.webhook.processor.config.ProcessorProperties;
import io.github.hps03.webhook.processor.exception.LockAcquisitionException;
import io.github.hps03.webhook.processor.metrics.IdempotencyMetrics;
import io.micrometer.core.instrument.Timer;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.redisson.client.RedisException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * LAYER 2: per-payment distributed lock, {@code lock:payment:{paymentId}}.
 *
 * <p><b>Why a lock when Kafka already sends one payment's events to one partition and one
 * consumer?</b> That holds only in the steady state. Events for the same payment CAN run in
 * parallel when:
 * <ul>
 *   <li>a consumer rebalance moves the partition while the old owner is still mid-event
 *       (slow or paused "zombie" consumer);</li>
 *   <li>the parked-event sweeper or the DLQ replay endpoint (Phase 4) reprocesses an event
 *       while the consumer handles a new one for the same payment;</li>
 *   <li>several processor instances run any of the above at once.</li>
 * </ul>
 * The lock makes those cases wait in Redis instead of piling onto the same Postgres row lock
 * and holding DB connections while they wait.
 *
 * <p><b>Lease time, not watchdog.</b> We pass an explicit lease (30s), so the lock auto-expires
 * if this JVM dies OR hangs (long GC pause), and a payment can never stay locked forever. The
 * catch: if processing outlives the lease, a second worker can enter. Redis locks are not
 * fencing tokens. That is why Layer 3 (SELECT ... FOR UPDATE + unique event_id + @Version)
 * still makes the result correct: the lock is for efficiency, the DB is for correctness.
 *
 * <p>If Redis is down we run WITHOUT the lock (degraded mode, counted in a metric) instead of
 * stopping all processing; the DB row lock still serialises per payment.
 */
@Component
public class PaymentLockManager {

    private static final Logger log = LoggerFactory.getLogger(PaymentLockManager.class);
    private static final String KEY_PREFIX = "lock:payment:";

    private final RedissonClient redisson;
    private final ProcessorProperties properties;
    private final IdempotencyMetrics metrics;

    public PaymentLockManager(RedissonClient redisson, ProcessorProperties properties, IdempotencyMetrics metrics) {
        this.redisson = redisson;
        this.properties = properties;
        this.metrics = metrics;
    }

    public <T> T withPaymentLock(String paymentId, Supplier<T> work) {
        RLock lock = redisson.getLock(KEY_PREFIX + paymentId);
        boolean acquired;
        Timer.Sample wait = Timer.start();
        try {
            acquired = lock.tryLock(properties.idempotency().lockWaitTime().toMillis(),
                    properties.idempotency().lockLeaseTime().toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new LockAcquisitionException(paymentId);
        } catch (RedisException e) {
            metrics.redisDegraded("lock");
            log.warn("Redis unavailable, processing payment {} without distributed lock: {}", paymentId, e.getMessage());
            return work.get();
        } finally {
            wait.stop(metrics.lockWait());
        }

        if (!acquired) {
            throw new LockAcquisitionException(paymentId);
        }
        try {
            return work.get();
        } finally {
            unlockQuietly(lock, paymentId);
        }
    }

    private void unlockQuietly(RLock lock, String paymentId) {
        try {
            if (lock.isHeldByCurrentThread()) {
                lock.unlock();
            } else {
                // Lease expired during processing. The DB-level guarantees covered us.
                log.warn("Lock lease for payment {} expired before processing finished", paymentId);
            }
        } catch (RedisException | IllegalMonitorStateException e) {
            // Unlock failure is harmless: the lease expires by itself.
            log.warn("Could not release lock for payment {}: {}", paymentId, e.getMessage());
        }
    }
}
