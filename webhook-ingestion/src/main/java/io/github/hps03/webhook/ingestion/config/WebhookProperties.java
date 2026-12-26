package io.github.hps03.webhook.ingestion.config;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;

/**
 * Typed, validated binding of the {@code webhook.*} block in application.yml.
 * {@code @Validated} makes the app refuse to start with a missing secret, which beats
 * discovering it on the first production webhook.
 */
@Validated
@ConfigurationProperties("webhook")
public record WebhookProperties(
        @NotBlank String signingSecret,
        @NotNull Duration timestampTolerance
) {
}
