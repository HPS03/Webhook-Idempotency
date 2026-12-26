package io.github.hps03.webhook.processor.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;

/** A message that exhausted processing. Inserts go through DeadLetterEventRepository's idempotent SQL. */
@Entity
@Table(name = "dead_letter_events")
public class DeadLetterEvent {

    public enum Status { PENDING, REPLAYED, DISCARDED }

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "event_id")
    private String eventId;

    @Column(name = "payment_id")
    private String paymentId;

    @Column(name = "source_topic", nullable = false)
    private String sourceTopic;

    @Column(name = "source_partition")
    private Integer sourcePartition;

    @Column(name = "source_offset")
    private Long sourceOffset;

    @Column(name = "message_key")
    private String messageKey;

    @Column(columnDefinition = "text")
    private String payload;

    @Column(name = "error_class")
    private String errorClass;

    @Column(name = "error_message", columnDefinition = "text")
    private String errorMessage;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private Status status;

    @Column(name = "replay_count", nullable = false)
    private int replayCount;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "last_replayed_at")
    private Instant lastReplayedAt;

    protected DeadLetterEvent() {
    }

    public void markReplayed() {
        status = Status.REPLAYED;
        replayCount++;
        lastReplayedAt = Instant.now();
    }

    public void markReplayFailed(String errorClass, String errorMessage) {
        replayCount++;
        lastReplayedAt = Instant.now();
        this.errorClass = errorClass;
        this.errorMessage = errorMessage;
    }

    public void markDiscarded() {
        status = Status.DISCARDED;
    }

    public Long getId() { return id; }
    public String getEventId() { return eventId; }
    public String getPaymentId() { return paymentId; }
    public String getSourceTopic() { return sourceTopic; }
    public Integer getSourcePartition() { return sourcePartition; }
    public Long getSourceOffset() { return sourceOffset; }
    public String getMessageKey() { return messageKey; }
    public String getPayload() { return payload; }
    public String getErrorClass() { return errorClass; }
    public String getErrorMessage() { return errorMessage; }
    public Status getStatus() { return status; }
    public int getReplayCount() { return replayCount; }
    public Instant getCreatedAt() { return createdAt; }
    public Instant getLastReplayedAt() { return lastReplayedAt; }
}
