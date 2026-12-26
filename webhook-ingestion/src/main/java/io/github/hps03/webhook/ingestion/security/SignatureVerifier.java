package io.github.hps03.webhook.ingestion.security;

import io.github.hps03.webhook.common.security.WebhookSignature;
import io.github.hps03.webhook.ingestion.config.WebhookProperties;
import org.springframework.stereotype.Component;

import java.time.Clock;

/** Spring-facing wrapper around the shared {@link WebhookSignature} logic. */
@Component
public class SignatureVerifier {

    private final WebhookProperties properties;
    private final Clock clock;

    public SignatureVerifier(WebhookProperties properties, Clock clock) {
        this.properties = properties;
        this.clock = clock;
    }

    /** @throws InvalidSignatureException if the header is missing, malformed, stale or wrong */
    public void verify(String signatureHeader, byte[] rawBody) {
        WebhookSignature.Result result = WebhookSignature.verify(
                properties.signingSecret(), signatureHeader, rawBody, clock.instant(), properties.timestampTolerance());
        if (!result.isValid()) {
            throw new InvalidSignatureException(result);
        }
    }
}
