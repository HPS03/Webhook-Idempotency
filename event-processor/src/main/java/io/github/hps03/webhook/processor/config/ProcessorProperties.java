package io.github.hps03.webhook.processor.config;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;

/** Binding of the {@code app.*} block in application.yml. */
@Validated
@ConfigurationProperties("app")
public record ProcessorProperties(
        @Valid @NotNull Kafka kafka,
        @Valid @NotNull Idempotency idempotency,
        @Valid @NotNull Parking parking,
        @Valid @NotNull Retry retry,
        @Valid @NotNull Outbox outbox,
        @Valid @NotNull Admin admin
) {

    public record Kafka(@Valid @NotNull Topics topics) {
        public record Topics(@NotBlank String paymentEvents, @NotBlank String paymentEventsDlt,
                             @NotBlank String orderEvents) {
        }
    }

    public record Idempotency(
            /* How long a DONE key is remembered. */
            @NotNull Duration redisKeyTtl,
            /* How long a PROCESSING claim lingers if its owner dies. Not a correctness setting. */
            @NotNull Duration processingKeyTtl,
            @NotNull Duration lockWaitTime,
            @NotNull Duration lockLeaseTime
    ) {
    }

    public record Parking(
            /* How often the sweeper looks for parked events that are due for a retry. */
            @NotNull Duration sweepInterval,
            /* Delay before a parked event's first sweeper retry (it doubles on each attempt). */
            @NotNull Duration initialRetryDelay,
            @NotNull Duration maxRetryDelay,
            @Min(1) int sweepBatchSize,
            /* After this many sweeper attempts a parked event is moved to the dead-letter table. */
            @Min(1) int maxAttempts
    ) {
    }

    /** Blocking retries in the Kafka consumer before a record goes to the DLT. */
    public record Retry(
            @NotNull Duration initialInterval,
            double multiplier,
            @NotNull Duration maxInterval,
            @Min(0) int maxRetries
    ) {
    }

    public record Outbox(
            boolean enabled,
            @NotNull Duration pollInterval,
            @Min(1) int batchSize,
            @NotNull Duration sendTimeout,
            /* Published rows older than this are deleted. */
            @NotNull Duration retention
    ) {
    }

    /** Shared token for /admin/** (stand-in for real auth such as OAuth2 or mTLS in production). */
    public record Admin(@NotBlank String token) {
    }
}
