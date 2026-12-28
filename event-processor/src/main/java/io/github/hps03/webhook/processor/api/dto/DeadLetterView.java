package io.github.hps03.webhook.processor.api.dto;

import io.github.hps03.webhook.processor.entity.DeadLetterEvent;

import java.time.Instant;

public record DeadLetterView(
        long id,
        String eventId,
        String paymentId,
        String sourceTopic,
        Integer sourcePartition,
        Long sourceOffset,
        String errorClass,
        String errorMessage,
        DeadLetterEvent.Status status,
        int replayCount,
        Instant createdAt,
        Instant lastReplayedAt,
        String payload
) {
    public static DeadLetterView from(DeadLetterEvent e) {
        return new DeadLetterView(e.getId(), e.getEventId(), e.getPaymentId(), e.getSourceTopic(),
                e.getSourcePartition(), e.getSourceOffset(), e.getErrorClass(), e.getErrorMessage(),
                e.getStatus(), e.getReplayCount(), e.getCreatedAt(), e.getLastReplayedAt(), e.getPayload());
    }
}
