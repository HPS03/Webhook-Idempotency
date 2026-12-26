package io.github.hps03.webhook.ingestion.messaging;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.hps03.webhook.common.security.WebhookSignature;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end through a real Kafka broker (KRaft, same image as docker-compose):
 * signed HTTP request -> ingestion -> payment-events topic.
 */
@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = "webhook.signing-secret=" + WebhookToKafkaIT.SECRET)
class WebhookToKafkaIT {

    static final String SECRET = "it-secret";
    private static final String TOPIC = "payment-events";

    @Container
    @ServiceConnection   // wires spring.kafka.bootstrap-servers to the container automatically
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.9.1");

    @Autowired
    TestRestTemplate http;

    @Autowired
    ObjectMapper objectMapper;

    @BeforeAll
    static void createTopic() throws Exception {
        try (AdminClient admin = AdminClient.create(Map.of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(TOPIC, 6, (short) 1))).all().get();
        }
    }

    @Test
    void acceptedWebhookIsOnTheTopicKeyedByPaymentId() throws Exception {
        String paymentId = "pay_" + UUID.randomUUID();
        List<String> eventIds = List.of("evt_a_" + UUID.randomUUID(), "evt_b_" + UUID.randomUUID());

        for (String eventId : eventIds) {
            ResponseEntity<String> response = post(json(eventId, paymentId), true);
            assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        }
        // A forged request must never reach Kafka.
        ResponseEntity<String> forged = post(json("evt_forged", paymentId), false);
        assertThat(forged.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);

        List<ConsumerRecord<String, String>> records = consumeAll(paymentId);

        assertThat(records).hasSize(2);
        // Same key -> same partition -> ordering per payment is preserved.
        assertThat(records).allSatisfy(r -> assertThat(r.key()).isEqualTo(paymentId));
        assertThat(records).extracting(ConsumerRecord::partition).containsOnly(records.getFirst().partition());

        List<String> consumedIds = new ArrayList<>();
        for (ConsumerRecord<String, String> r : records) {
            JsonNode node = objectMapper.readTree(r.value());
            consumedIds.add(node.get("eventId").asText());
            // ISO-8601 string, not epoch decimals: proves our ObjectMapper-based serializer is used.
            assertThat(node.get("occurredAt").asText()).isEqualTo("2026-10-19T10:15:30Z");
            assertThat(new String(r.headers().lastHeader("eventId").value(), StandardCharsets.UTF_8))
                    .isEqualTo(node.get("eventId").asText());
            assertThat(r.headers().lastHeader("__TypeId__")).isNull();
        }
        assertThat(consumedIds).containsExactlyElementsOf(eventIds); // in send order
    }

    private ResponseEntity<String> post(String body, boolean validSignature) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        String secret = validSignature ? SECRET : "wrong";
        headers.set(WebhookSignature.HEADER,
                WebhookSignature.sign(secret, Instant.now().getEpochSecond(), body.getBytes(StandardCharsets.UTF_8)));
        return http.postForEntity("/webhooks/payments", new HttpEntity<>(body, headers), String.class);
    }

    private static List<ConsumerRecord<String, String>> consumeAll(String paymentId) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "it-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        List<ConsumerRecord<String, String>> result = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(TOPIC));
            long deadline = System.currentTimeMillis() + 15_000;
            while (System.currentTimeMillis() < deadline && result.size() < 2) {
                ConsumerRecords<String, String> polled = consumer.poll(Duration.ofMillis(500));
                polled.forEach(r -> {
                    if (paymentId.equals(r.key())) {
                        result.add(r);
                    }
                });
            }
            // Short extra poll: make sure nothing unexpected (e.g. the forged event) shows up.
            consumer.poll(Duration.ofSeconds(1)).forEach(r -> {
                if (paymentId.equals(r.key())) {
                    result.add(r);
                }
            });
        }
        return result;
    }

    private static String json(String eventId, String paymentId) {
        return """
                {"eventId":"%s","eventType":"PAYMENT_SUCCESS","paymentId":"%s","orderId":"ord_1",
                 "amountMinor":49900,"currency":"INR","occurredAt":"2026-10-19T10:15:30Z"}""".formatted(eventId, paymentId);
    }
}
