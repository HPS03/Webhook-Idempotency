package io.github.hps03.webhook.processor.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;

/**
 * Read model of processed_events. Rows are written only by the atomic
 * {@code INSERT ... ON CONFLICT DO NOTHING} in ProcessedEventRepository, never via save().
 */
@Entity
@Table(name = "processed_events")
public class ProcessedEvent {

    @Id
    @Column(name = "event_id")
    private String eventId;

    @Column(name = "payment_id", nullable = false)
    private String paymentId;

    @Column(name = "event_type", nullable = false)
    private String eventType;

    @Column(name = "processed_at", nullable = false)
    private Instant processedAt;

    protected ProcessedEvent() {
    }

    public String getEventId() { return eventId; }
    public String getPaymentId() { return paymentId; }
    public String getEventType() { return eventType; }
    public Instant getProcessedAt() { return processedAt; }
}
