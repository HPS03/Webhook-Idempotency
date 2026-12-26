package io.github.hps03.webhook.processor.repository;

import io.github.hps03.webhook.processor.entity.ProcessedEvent;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;

public interface ProcessedEventRepository extends JpaRepository<ProcessedEvent, String> {

    /**
     * LAYER 3 dedup. Returns 1 if this transaction claimed the eventId, 0 if it already exists.
     *
     * <p>Why ON CONFLICT DO NOTHING instead of a plain INSERT and catching the unique violation?
     * Same guarantee (the PK on event_id), but in PostgreSQL a failed statement aborts the
     * whole transaction, so after a caught violation we could not continue in it. ON CONFLICT
     * lets the database report "duplicate" as a row count, with no exception and no aborted
     * transaction. If two transactions race on the same id, the second one waits for the
     * first to commit and then gets 0. A duplicate can never commit twice.
     */
    @Modifying
    @Query(value = """
            INSERT INTO processed_events (event_id, payment_id, event_type, processed_at)
            VALUES (:eventId, :paymentId, :eventType, now())
            ON CONFLICT (event_id) DO NOTHING
            """, nativeQuery = true)
    int insertIfAbsent(@Param("eventId") String eventId, @Param("paymentId") String paymentId,
                       @Param("eventType") String eventType);

    List<ProcessedEvent> findByPaymentIdOrderByProcessedAtAsc(String paymentId);
}
