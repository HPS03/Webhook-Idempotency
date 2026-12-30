package io.github.hps03.webhook.processor.support;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.hps03.webhook.common.event.PaymentWebhookEvent;
import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.util.concurrent.TimeUnit;

/**
 * Full processor with REAL Kafka listeners (main + DLT), outbox publisher and sweeper.
 * Timings are shrunk so retry/backoff paths finish in about a second.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "app.retry.initial-interval=200ms",
        "app.retry.max-retries=3",
        "app.idempotency.lock-wait-time=200ms",
        "app.outbox.poll-interval=200ms",
        "app.parking.sweep-interval=1h",
        "app.parking.max-attempts=2",
        "app.admin.token=test-admin-token"
})
public abstract class AbstractKafkaIT {

    protected static final String ADMIN_TOKEN = "test-admin-token";

    @DynamicPropertySource
    static void containerProperties(DynamicPropertyRegistry registry) {
        AbstractProcessorIT.registerDbAndRedis(registry);
        registry.add("spring.kafka.bootstrap-servers", () -> SharedContainers.kafka().getBootstrapServers());
    }

    @Autowired protected JdbcTemplate jdbc;
    @Autowired protected RedissonClient redisson;
    @Autowired protected KafkaTemplate<String, String> kafkaTemplate;
    @Autowired protected ObjectMapper objectMapper;
    @Autowired protected MeterRegistry meterRegistry;

    @BeforeEach
    void cleanRedis() {
        // Tables are not truncated: Kafka topics persist across tests, so every test uses its own
        // fresh paymentIds/eventIds and only queries its own rows.
        redisson.getKeys().flushall();
    }

    protected void publish(PaymentWebhookEvent event) {
        try {
            publishRaw(event.paymentId(), objectMapper.writeValueAsString(event));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }

    protected void publishRaw(String key, String value) {
        try {
            kafkaTemplate.send("payment-events", key, value).get(10, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    protected double counter(String name, String... tags) {
        var c = meterRegistry.find(name).tags(tags).counter();
        return c == null ? 0 : c.count();
    }
}
