package io.github.hps03.webhook.ingestion;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Edge service that receives gateway webhooks.
 * Responsibility is intentionally tiny: authenticate (HMAC), validate, hand off to Kafka, ack.
 * No business logic here, so the 200 goes back in milliseconds and the gateway has no reason
 * to retry (fewer duplicates at the source).
 */
@SpringBootApplication
public class WebhookIngestionApplication {
    public static void main(String[] args) {
        SpringApplication.run(WebhookIngestionApplication.class, args);
    }
}
