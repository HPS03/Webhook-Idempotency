package io.github.hps03.webhook.ingestion.config;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;

/** Binding of {@code app.kafka.*}. */
@Validated
@ConfigurationProperties("app.kafka")
public record KafkaTopicProperties(
        @NotBlank String paymentEventsTopic,
        /* How long the HTTP request waits for the broker to acknowledge the write. */
        @NotNull Duration publishTimeout
) {
}
