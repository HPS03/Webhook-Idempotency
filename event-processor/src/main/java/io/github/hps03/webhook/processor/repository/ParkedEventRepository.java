package io.github.hps03.webhook.processor.repository;

import io.github.hps03.webhook.processor.entity.ParkedEvent;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;

public interface ParkedEventRepository extends JpaRepository<ParkedEvent, String> {

    /** Parking the same early event twice (a duplicate delivery) is a no-op. */
    @Modifying
    @Query(value = """
            INSERT INTO parked_events (event_id, payment_id, event_type, payload, reason, attempts, parked_at, next_attempt_at)
            VALUES (:eventId, :paymentId, :eventType, CAST(:payload AS jsonb), :reason, 0, now(), :nextAttemptAt)
            ON CONFLICT (event_id) DO NOTHING
            """, nativeQuery = true)
    int insertIfAbsent(@Param("eventId") String eventId, @Param("paymentId") String paymentId,
                       @Param("eventType") String eventType, @Param("payload") String payload,
                       @Param("reason") String reason, @Param("nextAttemptAt") Instant nextAttemptAt);

    List<ParkedEvent> findByPaymentIdOrderByParkedAtAsc(String paymentId);

    @Query("select distinct p.paymentId from ParkedEvent p where p.nextAttemptAt <= :now")
    List<String> findDuePaymentIds(@Param("now") Instant now, Pageable page);

    @Modifying
    @Query("delete from ParkedEvent p where p.eventId = :eventId")
    int deleteByEventId(@Param("eventId") String eventId);

    @Modifying
    @Query("""
            update ParkedEvent p set p.attempts = p.attempts + 1, p.reason = :reason, p.nextAttemptAt = :nextAttemptAt
            where p.eventId = :eventId
            """)
    int reschedule(@Param("eventId") String eventId, @Param("reason") String reason,
                   @Param("nextAttemptAt") Instant nextAttemptAt);
}
