package io.github.hps03.webhook.processor;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Consumes {@code payment-events} and applies each event exactly-once-in-effect using
 * three idempotency layers (Redis SETNX -> Redisson lock -> DB unique constraint).
 */
@SpringBootApplication
public class EventProcessorApplication {
    public static void main(String[] args) {
        SpringApplication.run(EventProcessorApplication.class, args);
    }
}
