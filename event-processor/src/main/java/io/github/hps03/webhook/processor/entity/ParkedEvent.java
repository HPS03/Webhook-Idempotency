package io.github.hps03.webhook.processor.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import java.time.Instant;

/** An early event waiting for its predecessor. See V1__init_schema.sql for the rationale. */
@Entity
@Table(name = "parked_events")
public class ParkedEvent {

    @Id
    @Column(name = "event_id")
    private String eventId;

    @Column(name = "payment_id", nullable = false)
    private String paymentId;

    @Column(name = "event_type", nullable = false)
    private String eventType;

    @JdbcTypeCode(SqlTypes.JSON)
    @Column(nullable = false, columnDefinition = "jsonb")
    private String payload;

    @Column(nullable = false)
    private String reason;

    @Column(nullable = false)
    private int attempts;

    @Column(name = "parked_at", nullable = false)
    private Instant parkedAt;

    @Column(name = "next_attempt_at", nullable = false)
    private Instant nextAttemptAt;

    protected ParkedEvent() {
    }

    public String getEventId() { return eventId; }
    public String getPaymentId() { return paymentId; }
    public String getEventType() { return eventType; }
    public String getPayload() { return payload; }
    public String getReason() { return reason; }
    public int getAttempts() { return attempts; }
    public Instant getParkedAt() { return parkedAt; }
    public Instant getNextAttemptAt() { return nextAttemptAt; }
}
