package io.github.hps03.webhook.processor.idempotency;

import io.github.hps03.webhook.processor.config.ProcessorProperties;
import io.github.hps03.webhook.processor.metrics.IdempotencyMetrics;
import org.redisson.api.RBucket;
import org.redisson.api.RedissonClient;
import org.redisson.client.RedisException;
import org.redisson.client.codec.StringCodec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * LAYER 1: fast-path duplicate filter, one Redis key per event with TWO states.
 * <pre>
 *   claim:     SET event:{eventId} PROCESSING NX EX 60      (atomic: one winner among N copies)
 *   finished:  SET event:{eventId} DONE          EX 86400   (after the DB transaction committed)
 * </pre>
 * <b>Only DONE short-circuits.</b> Why two states instead of one "SET NX EX 86400"? With a single
 * state the key means "seen", not "done". If a worker is killed (kill -9, OOM, node loss) after
 * SET NX but before its DB commit, the offset is not committed and Kafka redelivers, but the
 * redelivery finds the key and is acked as a duplicate: the event is silently lost. Deleting the
 * key in a catch block cannot help, because a killed process runs no catch block.
 *
 * <p>With two states, a PROCESSING key means "in flight, or its owner died". That copy is not
 * dropped: it goes through the lock to Layer 3, which decides from the database. Under the lock it
 * checks Redis again, so copies that waited for a live owner still stop at DONE without a DB query.
 * The PROCESSING TTL only bounds how long a dead owner's claim lingers; correctness never depends on it.
 *
 * <p>Layer 1 can only skip work Layer 3 would also reject, so it fails OPEN when Redis is down.
 */
@Component
public class RedisDeduplicator {

    public enum Claim {
        /** This caller owns the event (first copy seen). */
        CLAIMED,
        /** The event was fully processed before: drop it. */
        DONE,
        /** Another copy is in flight, its owner died, or Redis is unavailable: let Layers 2/3 decide. */
        UNKNOWN
    }

    static final String PROCESSING = "PROCESSING";
    static final String DONE = "DONE";

    private static final Logger log = LoggerFactory.getLogger(RedisDeduplicator.class);
    private static final String KEY_PREFIX = "event:";

    private final RedissonClient redisson;
    private final ProcessorProperties properties;
    private final IdempotencyMetrics metrics;

    public RedisDeduplicator(RedissonClient redisson, ProcessorProperties properties, IdempotencyMetrics metrics) {
        this.redisson = redisson;
        this.properties = properties;
        this.metrics = metrics;
    }

    public Claim tryClaim(String eventId) {
        try {
            RBucket<String> key = bucket(eventId);
            if (key.setIfAbsent(PROCESSING, properties.idempotency().processingKeyTtl())) {
                return Claim.CLAIMED;
            }
            return DONE.equals(key.get()) ? Claim.DONE : Claim.UNKNOWN;
        } catch (RedisException e) {
            metrics.redisDegraded("dedup_claim");
            log.warn("Redis unavailable for dedup of {}, falling back to DB check: {}", eventId, e.getMessage());
            return Claim.UNKNOWN;
        }
    }

    /** Re-check under the payment lock: did the copy we waited for finish? */
    public boolean isDone(String eventId) {
        try {
            return DONE.equals(bucket(eventId).get());
        } catch (RedisException e) {
            metrics.redisDegraded("dedup_check");
            return false;
        }
    }

    /** Called after the DB transaction committed (any outcome). Remembered for the full TTL. */
    public void markDone(String eventId) {
        try {
            bucket(eventId).set(DONE, properties.idempotency().redisKeyTtl());
        } catch (RedisException e) {
            // Harmless: later copies go to Layer 3 instead of stopping here.
            metrics.redisDegraded("dedup_mark_done");
            log.warn("Could not mark {} done in Redis: {}", eventId, e.getMessage());
        }
    }

    /** Undo our claim when processing failed, so the Kafka retry is treated as a first attempt. */
    public void release(String eventId) {
        try {
            bucket(eventId).delete();
        } catch (RedisException e) {
            // Also harmless now: a leftover PROCESSING key is never treated as a duplicate.
            metrics.redisDegraded("dedup_release");
            log.warn("Could not release dedup key for {}: {}", eventId, e.getMessage());
        }
    }

    private RBucket<String> bucket(String eventId) {
        return redisson.getBucket(KEY_PREFIX + eventId, StringCodec.INSTANCE);
    }
}
