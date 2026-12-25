package io.github.hps03.webhook.gateway.api.dto;

import io.github.hps03.webhook.gateway.config.GatewayProperties.Faults;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;

import java.time.Duration;

/**
 * POST /simulations body. Every fault knob is optional; anything left out uses the default
 * from application.yml.
 */
public record SimulationRequest(
        @NotNull @Min(1) @Max(100_000) Integer payments,
        @Min(0) @Max(100) Integer duplicatePercent,
        @Min(0) @Max(100) Integer outOfOrderPercent,
        @Min(0) @Max(100) Integer concurrentDuplicatePercent,
        @Min(2) @Max(100) Integer concurrentCopies,
        @Min(0) @Max(60_000) Long maxRetryDelayMs,
        @Min(0) @Max(100) Integer refundPercent,
        @Min(0) @Max(100) Integer failurePercent,
        Long seed
) {
    private static final int DEFAULT_REFUND_PERCENT = 25;
    private static final int DEFAULT_FAILURE_PERCENT = 15;

    public Faults faultsOr(Faults defaults) {
        return new Faults(
                duplicatePercent != null ? duplicatePercent : defaults.duplicatePercent(),
                outOfOrderPercent != null ? outOfOrderPercent : defaults.outOfOrderPercent(),
                concurrentDuplicatePercent != null ? concurrentDuplicatePercent : defaults.concurrentDuplicatePercent(),
                concurrentCopies != null ? concurrentCopies : defaults.concurrentCopies(),
                maxRetryDelayMs != null ? Duration.ofMillis(maxRetryDelayMs) : defaults.maxRetryDelay());
    }

    public int refundPercentOrDefault() {
        return refundPercent != null ? refundPercent : DEFAULT_REFUND_PERCENT;
    }

    public int failurePercentOrDefault() {
        return failurePercent != null ? failurePercent : DEFAULT_FAILURE_PERCENT;
    }

    @AssertTrue(message = "refundPercent + failurePercent must be <= 100")
    boolean isLifecycleMixValid() {
        return refundPercentOrDefault() + failurePercentOrDefault() <= 100;
    }
}
