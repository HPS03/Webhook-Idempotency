package io.github.hps03.webhook.processor.support;

import io.github.hps03.webhook.common.event.EventType;
import io.github.hps03.webhook.common.event.PaymentWebhookEvent;
import org.junit.jupiter.api.BeforeEach;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.time.Instant;
import java.util.UUID;

/**
 * Real PostgreSQL + Redis (same images as docker-compose), started once and shared by all
 * test classes (singleton container pattern) to keep the suite fast.
 * The Kafka listener is not started here: these tests call the processor directly to test the
 * idempotency layers in isolation. The Kafka end-to-end tests come in Phase 5.
 */
@SpringBootTest(properties = {
        "spring.kafka.listener.auto-startup=false",
        "app.parking.sweep-interval=1h",  // tests trigger the sweeper explicitly
        "app.outbox.enabled=false"         // no broker in these tests
})
public abstract class AbstractProcessorIT {

    @DynamicPropertySource
    static void containerProperties(DynamicPropertyRegistry registry) {
        registerDbAndRedis(registry);
    }

    protected static void registerDbAndRedis(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", SharedContainers.POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", SharedContainers.POSTGRES::getUsername);
        registry.add("spring.datasource.password", SharedContainers.POSTGRES::getPassword);
        registry.add("spring.data.redis.host", SharedContainers.REDIS::getHost);
        registry.add("spring.data.redis.port", () -> SharedContainers.REDIS.getMappedPort(6379));
    }

    @Autowired
    protected JdbcTemplate jdbc;

    @Autowired
    protected RedissonClient redisson;

    @BeforeEach
    void cleanState() {
        jdbc.execute("TRUNCATE orders, processed_events, parked_events, outbox_events, dead_letter_events");
        redisson.getKeys().flushall();
    }

    protected static PaymentWebhookEvent event(EventType type, String paymentId) {
        return event("evt_" + UUID.randomUUID(), type, paymentId);
    }

    protected static PaymentWebhookEvent event(String eventId, EventType type, String paymentId) {
        return new PaymentWebhookEvent(eventId, type, paymentId, "ord_" + paymentId, 49_900L, "INR", Instant.now());
    }

    protected static String newPaymentId() {
        return "pay_" + UUID.randomUUID();
    }

    protected String status(String paymentId) {
        return jdbc.queryForObject("SELECT status FROM orders WHERE payment_id = ?", String.class, paymentId);
    }

    /** @Version column: 0 on creation, +1 per update. So it counts order updates exactly. */
    protected long version(String paymentId) {
        return jdbc.queryForObject("SELECT version FROM orders WHERE payment_id = ?", Long.class, paymentId);
    }

    protected int count(String table) {
        return jdbc.queryForObject("SELECT count(*) FROM " + table, Integer.class);
    }
}
