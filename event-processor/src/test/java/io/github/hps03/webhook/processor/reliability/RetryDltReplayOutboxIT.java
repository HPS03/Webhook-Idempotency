package io.github.hps03.webhook.processor.reliability;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.hps03.webhook.common.event.EventType;
import io.github.hps03.webhook.common.event.PaymentWebhookEvent;
import io.github.hps03.webhook.processor.service.IdempotentEventProcessor;
import io.github.hps03.webhook.processor.service.ParkedEventSweeper;
import io.github.hps03.webhook.processor.support.AbstractKafkaIT;
import io.github.hps03.webhook.processor.support.SharedContainers;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.redisson.api.RLock;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Phase 4 features through a real Kafka broker: retries, DLT, DLQ table, replay, outbox. */
class RetryDltReplayOutboxIT extends AbstractKafkaIT {

    @Autowired TestRestTemplate http;
    @Autowired IdempotentEventProcessor processor;
    @Autowired ParkedEventSweeper sweeper;

    // ------------------------------------------------------------------ DLT routing

    @Test
    void poisonMessageGoesStraightToTheDltWithoutRetries() {
        String key = "poison-" + UUID.randomUUID();
        double retriesBefore = counter("retries");

        publishRaw(key, "{this is not json");

        Map<String, Object> row = awaitDeadLetterByKey(key);
        assertThat(row.get("source_topic")).isEqualTo("payment-events");
        assertThat(row.get("source_offset")).isNotNull();
        assertThat((String) row.get("error_class")).endsWith("PoisonMessageException");
        assertThat(row.get("payload")).isEqualTo("{this is not json");
        assertThat(counter("retries") - retriesBefore).isZero();   // deterministic failure: no retries
    }

    @Test
    void invalidTransitionGoesToTheDltAndLeavesTheOrderUntouched() {
        String paymentId = "pay_" + UUID.randomUUID();
        publish(event(EventType.PAYMENT_SUCCESS, paymentId));
        PaymentWebhookEvent contradicting = event(EventType.PAYMENT_FAILED, paymentId);
        publish(contradicting);

        Map<String, Object> row = awaitDeadLetterByEventId(contradicting.eventId());
        assertThat((String) row.get("error_class")).endsWith("InvalidTransitionException");
        assertThat(status(paymentId)).isEqualTo("PAID");
    }

    @Test
    void transientFailureIsRetriedWithBackoffAndThenSucceeds() throws Exception {
        String paymentId = "pay_" + UUID.randomUUID();
        PaymentWebhookEvent event = event(EventType.PAYMENT_SUCCESS, paymentId);
        double retriesBefore = counter("retries");

        RLock lock = redisson.getLock("lock:payment:" + paymentId);
        lock.lock(30, TimeUnit.SECONDS);   // another "worker" holds the payment: the consumer cannot get in
        try {
            publish(event);
            await().atMost(Duration.ofSeconds(10)).until(() -> counter("retries") - retriesBefore >= 1);
        } finally {
            lock.unlock();                 // the blocker goes away before retries run out
        }

        await().atMost(Duration.ofSeconds(10)).until(() -> "PAID".equals(status(paymentId)));
        assertThat(countDeadLetters(event.eventId())).isZero();
    }

    @Test
    void persistentFailureLandsInTheDltAfterNRetriesAndCanBeReplayed() throws Exception {
        String paymentId = "pay_" + UUID.randomUUID();
        PaymentWebhookEvent event = event(EventType.PAYMENT_SUCCESS, paymentId);
        double retriesBefore = counter("retries");

        RLock lock = redisson.getLock("lock:payment:" + paymentId);
        lock.lock(60, TimeUnit.SECONDS);
        Map<String, Object> row;
        try {
            publish(event);
            row = awaitDeadLetterByEventId(event.eventId());
        } finally {
            lock.unlock();
        }
        assertThat((String) row.get("error_class")).endsWith("LockAcquisitionException");
        assertThat(counter("retries") - retriesBefore).isEqualTo(3);   // exactly max-retries, then DLT
        assertThat(status(paymentId)).isNull();                         // never applied

        long id = ((Number) row.get("id")).longValue();
        ResponseEntity<JsonNode> replay = admin(HttpMethod.POST, "/admin/dlq/" + id + "/replay", ADMIN_TOKEN);
        assertThat(replay.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(replay.getBody().get("outcome").asText()).isEqualTo("APPLIED");
        assertThat(status(paymentId)).isEqualTo("PAID");
        assertThat(jdbc.queryForObject("SELECT status FROM dead_letter_events WHERE id = ?", String.class, id))
                .isEqualTo("REPLAYED");

        // Replaying twice is refused (and would be a no-op anyway).
        assertThat(admin(HttpMethod.POST, "/admin/dlq/" + id + "/replay", ADMIN_TOKEN).getStatusCode())
                .isEqualTo(HttpStatus.CONFLICT);
        assertThat(version(paymentId)).isEqualTo(1);
    }

    // ------------------------------------------------------------------ admin API

    @Test
    void poisonDeadLetterCannotBeReplayedButCanBeDiscarded() {
        String key = "poison-" + UUID.randomUUID();
        publishRaw(key, "garbage");
        long id = ((Number) awaitDeadLetterByKey(key).get("id")).longValue();

        assertThat(admin(HttpMethod.POST, "/admin/dlq/" + id + "/replay", ADMIN_TOKEN).getStatusCode())
                .isEqualTo(HttpStatus.CONFLICT);
        assertThat(admin(HttpMethod.POST, "/admin/dlq/" + id + "/discard", ADMIN_TOKEN).getStatusCode())
                .isEqualTo(HttpStatus.NO_CONTENT);
        assertThat(jdbc.queryForObject("SELECT status FROM dead_letter_events WHERE id = ?", String.class, id))
                .isEqualTo("DISCARDED");
    }

    @Test
    void adminEndpointsRequireTheToken() {
        assertThat(admin(HttpMethod.GET, "/admin/dlq", null).getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
        assertThat(admin(HttpMethod.GET, "/admin/dlq", "wrong").getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
        assertThat(admin(HttpMethod.GET, "/admin/dlq", ADMIN_TOKEN).getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(admin(HttpMethod.POST, "/admin/dlq/999999999/replay", ADMIN_TOKEN).getStatusCode())
                .isEqualTo(HttpStatus.NOT_FOUND);
    }

    @Test
    void parkedEventThatNeverBecomesValidIsMovedToTheDeadLetterTable() {
        String paymentId = "pay_" + UUID.randomUUID();
        PaymentWebhookEvent refund = event(EventType.REFUND_INITIATED, paymentId);
        processor.process(refund);   // parked: the payment never succeeds
        jdbc.update("UPDATE parked_events SET attempts = 2, next_attempt_at = now() - interval '1 second' WHERE event_id = ?",
                refund.eventId());

        sweeper.sweep();             // max-attempts = 2 in this test context

        assertThat(jdbc.queryForObject("SELECT count(*) FROM parked_events WHERE event_id = ?", Integer.class,
                refund.eventId())).isZero();
        Map<String, Object> row = jdbc.queryForMap("SELECT * FROM dead_letter_events WHERE event_id = ?", refund.eventId());
        assertThat(row.get("source_topic")).isEqualTo("parked_events");
        assertThat(row.get("source_offset")).isNull();
        assertThat(row.get("error_class")).isEqualTo("ParkedTooLong");
    }

    // ------------------------------------------------------------------ outbox

    @Test
    void appliedTransitionsArePublishedToOrderEventsViaTheOutbox() throws Exception {
        String paymentId = "pay_" + UUID.randomUUID();
        String orderId = "ord_" + paymentId;
        publish(event(EventType.PAYMENT_SUCCESS, paymentId));
        publish(event(EventType.REFUND_INITIATED, paymentId));

        List<ConsumerRecord<String, String>> records = consumeOrderEvents(orderId, 2);

        assertThat(records).hasSize(2);
        JsonNode first = objectMapper.readTree(records.get(0).value());
        JsonNode second = objectMapper.readTree(records.get(1).value());
        assertThat(first.get("newStatus").asText()).isEqualTo("PAID");
        assertThat(first.get("orderVersion").asLong()).isEqualTo(1);
        assertThat(second.get("previousStatus").asText()).isEqualTo("PAID");
        assertThat(second.get("newStatus").asText()).isEqualTo("REFUND_PENDING");
        assertThat(second.get("orderVersion").asLong()).isEqualTo(2);
        assertThat(new String(records.get(0).headers().lastHeader("eventId").value(), StandardCharsets.UTF_8))
                .isEqualTo(first.get("eventId").asText());

        await().atMost(Duration.ofSeconds(5)).until(() -> jdbc.queryForObject(
                "SELECT count(*) FROM outbox_events WHERE aggregate_id = ? AND published_at IS NULL", Integer.class, orderId) == 0);
    }

    // ------------------------------------------------------------------ helpers

    private static PaymentWebhookEvent event(EventType type, String paymentId) {
        return new PaymentWebhookEvent("evt_" + UUID.randomUUID(), type, paymentId, "ord_" + paymentId, 49_900L, "INR",
                Instant.now());
    }

    private String status(String paymentId) {
        List<String> s = jdbc.queryForList("SELECT status FROM orders WHERE payment_id = ?", String.class, paymentId);
        return s.isEmpty() ? null : s.getFirst();
    }

    private long version(String paymentId) {
        return jdbc.queryForObject("SELECT version FROM orders WHERE payment_id = ?", Long.class, paymentId);
    }

    private int countDeadLetters(String eventId) {
        return jdbc.queryForObject("SELECT count(*) FROM dead_letter_events WHERE event_id = ?", Integer.class, eventId);
    }

    private Map<String, Object> awaitDeadLetterByEventId(String eventId) {
        await().atMost(Duration.ofSeconds(20)).until(() -> countDeadLetters(eventId) > 0);
        return jdbc.queryForMap("SELECT * FROM dead_letter_events WHERE event_id = ?", eventId);
    }

    private Map<String, Object> awaitDeadLetterByKey(String key) {
        await().atMost(Duration.ofSeconds(20)).until(() -> jdbc.queryForObject(
                "SELECT count(*) FROM dead_letter_events WHERE message_key = ?", Integer.class, key) > 0);
        return jdbc.queryForMap("SELECT * FROM dead_letter_events WHERE message_key = ?", key);
    }

    private ResponseEntity<JsonNode> admin(HttpMethod method, String path, String token) {
        HttpHeaders headers = new HttpHeaders();
        if (token != null) {
            headers.set("X-Admin-Token", token);
        }
        return http.exchange(path, method, new HttpEntity<>(headers), JsonNode.class);
    }

    private List<ConsumerRecord<String, String>> consumeOrderEvents(String orderId, int expected) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, SharedContainers.kafka().getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "it-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        List<ConsumerRecord<String, String>> result = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of("order-events"));
            long deadline = System.currentTimeMillis() + 20_000;
            while (System.currentTimeMillis() < deadline && result.size() < expected) {
                consumer.poll(Duration.ofMillis(300)).forEach(r -> {
                    if (orderId.equals(r.key())) {
                        result.add(r);
                    }
                });
            }
        }
        return result;
    }
}
