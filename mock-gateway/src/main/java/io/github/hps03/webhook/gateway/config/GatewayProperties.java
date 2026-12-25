package io.github.hps03.webhook.gateway.config;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;

/** Binding of the {@code gateway.*} block in application.yml. */
@Validated
@ConfigurationProperties("gateway")
public record GatewayProperties(
        @NotBlank String targetUrl,
        @NotBlank String signingSecret,
        @Valid @NotNull Delivery delivery,
        @Valid @NotNull Faults faults
) {

    /** How the gateway itself retries, like a real gateway (Stripe retries for up to 3 days). */
    public record Delivery(
            @Min(1) int maxAttempts,
            @NotNull Duration initialBackoff,
            @NotNull Duration maxBackoff,
            @NotNull Duration connectTimeout,
            @NotNull Duration readTimeout,
            /* Upper bound on simultaneous HTTP requests, so a big simulation cannot DoS ingestion. */
            @Min(1) int maxInFlight
    ) {
    }

    /** Default fault-injection settings. Each simulation request can override them. */
    public record Faults(
            /* % of events that get an extra, delayed re-delivery (gateway "thought" it timed out). */
            @Min(0) @Max(100) int duplicatePercent,
            /* % of multi-event payments whose events are sent in the wrong order. */
            @Min(0) @Max(100) int outOfOrderPercent,
            /* % of events delivered as a burst of simultaneous identical copies. */
            @Min(0) @Max(100) int concurrentDuplicatePercent,
            /* Copies per concurrent burst. */
            @Min(2) @Max(100) int concurrentCopies,
            /* Upper bound of the random delay before a duplicate re-delivery. */
            @NotNull Duration maxRetryDelay
    ) {
    }
}
