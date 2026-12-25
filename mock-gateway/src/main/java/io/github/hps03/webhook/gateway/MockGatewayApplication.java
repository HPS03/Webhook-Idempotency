package io.github.hps03.webhook.gateway;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Simulated payment gateway (think Stripe / Razorpay).
 * Phase 2 adds: signed webhook delivery + fault injection (duplicates, reordering, delays,
 * concurrent duplicate bursts).
 */
@SpringBootApplication
public class MockGatewayApplication {
    public static void main(String[] args) {
        SpringApplication.run(MockGatewayApplication.class, args);
    }
}
