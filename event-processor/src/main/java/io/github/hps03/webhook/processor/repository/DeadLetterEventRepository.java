package io.github.hps03.webhook.processor.repository;

import io.github.hps03.webhook.processor.entity.DeadLetterEvent;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface DeadLetterEventRepository extends JpaRepository<DeadLetterEvent, Long> {

    /**
     * Idempotent insert. The DLT consumer is at-least-once too, and the same source record can
     * even be dead-lettered twice (DLT publish succeeded, offset commit did not). The unique key
     * on the ORIGINAL coordinates (topic, partition, offset) turns both cases into one row.
     */
    @Modifying
    @Query(value = """
            INSERT INTO dead_letter_events (event_id, payment_id, source_topic, source_partition, source_offset,
                                            message_key, payload, error_class, error_message, status, created_at)
            VALUES (:eventId, :paymentId, :sourceTopic, :sourcePartition, :sourceOffset,
                    :messageKey, :payload, :errorClass, :errorMessage, 'PENDING', now())
            ON CONFLICT (source_topic, source_partition, source_offset) DO NOTHING
            """, nativeQuery = true)
    int insertIfAbsent(@Param("eventId") String eventId, @Param("paymentId") String paymentId,
                       @Param("sourceTopic") String sourceTopic, @Param("sourcePartition") Integer sourcePartition,
                       @Param("sourceOffset") Long sourceOffset, @Param("messageKey") String messageKey,
                       @Param("payload") String payload, @Param("errorClass") String errorClass,
                       @Param("errorMessage") String errorMessage);

    Page<DeadLetterEvent> findByStatusOrderByCreatedAtDesc(DeadLetterEvent.Status status, Pageable pageable);

    long countByStatus(DeadLetterEvent.Status status);
}
