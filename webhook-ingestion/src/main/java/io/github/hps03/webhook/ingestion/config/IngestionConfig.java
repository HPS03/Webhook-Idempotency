package io.github.hps03.webhook.ingestion.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.boot.autoconfigure.kafka.DefaultKafkaProducerFactoryCustomizer;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.support.serializer.JsonSerializer;

import java.time.Clock;

@Configuration
@EnableConfigurationProperties({WebhookProperties.class, KafkaTopicProperties.class})
public class IngestionConfig {

    /** Injected wherever "now" is needed, so tests can pin time (signature tolerance checks). */
    @Bean
    Clock clock() {
        return Clock.systemUTC();
    }

    /**
     * Keep Spring Boot's auto-configured producer (acks=all, idempotence, bootstrap servers from
     * properties or connection details) and only swap the value serializer for one that uses
     * Spring's ObjectMapper. Then Instants are written as ISO-8601 strings, exactly as the
     * REST layer reads them, and no Java class names leak into Kafka headers (consumers should
     * not depend on our package names).
     *
     * <p>A customizer rather than a hand-built ProducerFactory: building the factory ourselves
     * would bypass Boot's connection-details mechanism (used by Testcontainers and cloud
     * bindings) and silently connect to the wrong broker.
     */
    @Bean
    @SuppressWarnings({"unchecked", "rawtypes"})
    DefaultKafkaProducerFactoryCustomizer jsonValueSerializerCustomizer(ObjectMapper objectMapper) {
        return factory -> {
            JsonSerializer<Object> serializer = new JsonSerializer<>(objectMapper);
            serializer.setAddTypeInfo(false);
            ((DefaultKafkaProducerFactory) factory).setValueSerializer(serializer);
        };
    }
}
