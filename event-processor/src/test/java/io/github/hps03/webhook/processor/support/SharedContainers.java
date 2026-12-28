package io.github.hps03.webhook.processor.support;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;

import java.util.List;
import java.util.Map;

/**
 * Singleton containers (same images as docker-compose), started once per JVM and shared by
 * every integration test class. Ryuk removes them when the JVM exits.
 */
public final class SharedContainers {

    public static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");
    public static final GenericContainer<?> REDIS = new GenericContainer<>("redis:7.4-alpine").withExposedPorts(6379);
    private static KafkaContainer kafka;

    static {
        POSTGRES.start();
        REDIS.start();
    }

    private SharedContainers() {
    }

    /** Kafka starts lazily: the DB/Redis-only tests do not pay for it. */
    public static synchronized KafkaContainer kafka() {
        if (kafka == null) {
            kafka = new KafkaContainer("apache/kafka:3.9.1");
            kafka.start();
            // Same topology as infra/kafka/create-topics.sh.
            try (AdminClient admin = AdminClient.create(Map.of(
                    AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()))) {
                admin.createTopics(List.of(
                        new NewTopic("payment-events", 6, (short) 1),
                        new NewTopic("payment-events.DLT", 6, (short) 1),
                        new NewTopic("order-events", 6, (short) 1))).all().get();
            } catch (Exception e) {
                throw new IllegalStateException("Could not create topics", e);
            }
        }
        return kafka;
    }
}
