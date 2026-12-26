package io.github.hps03.webhook.ingestion.security;

import io.github.hps03.webhook.common.security.WebhookSignature;

/** Thrown when a webhook fails authentication. Mapped to HTTP 401. */
public class InvalidSignatureException extends RuntimeException {

    private final WebhookSignature.Result reason;

    public InvalidSignatureException(WebhookSignature.Result reason) {
        super("Webhook signature rejected: " + reason);
        this.reason = reason;
    }

    public WebhookSignature.Result reason() {
        return reason;
    }
}
