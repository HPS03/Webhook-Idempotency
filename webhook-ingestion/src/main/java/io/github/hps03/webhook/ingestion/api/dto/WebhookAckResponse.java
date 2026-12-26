package io.github.hps03.webhook.ingestion.api.dto;

/** Small response body; gateways only look at the status code, humans read the rest. */
public record WebhookAckResponse(String eventId, String status) {

    public static WebhookAckResponse accepted(String eventId) {
        return new WebhookAckResponse(eventId, "ACCEPTED");
    }
}
