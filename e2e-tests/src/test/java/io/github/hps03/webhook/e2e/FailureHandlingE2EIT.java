package io.github.hps03.webhook.e2e;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.hps03.webhook.common.event.PaymentWebhookEvent;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.redisson.Redisson;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.redisson.config.Config;

import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static io.github.hps03.webhook.common.event.EventType.PAYMENT_FAILED;
import static io.github.hps03.webhook.common.event.EventType.PAYMENT_SUCCESS;
import static io.github.hps03.webhook.e2e.E2EClient.event;
import static io.github.hps03.webhook.e2e.E2EClient.json;
import static io.github.hps03.webhook.e2e.E2EClient.newPaymentId;
import static io.github.hps03.webhook.e2e.E2EClient.orderStatus;
import static io.github.hps03.webhook.e2e.E2EClient.orderUpdates;
import static io.github.hps03.webhook.e2e.E2EClient.processorMetric;
import static io.github.hps03.webhook.e2e.E2EClient.queryLong;
import static io.github.hps03.webhook.e2e.E2EClient.queryString;
import static io.github.hps03.webhook.e2e.E2EClient.sendWebhook;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Required scenario 5 (DLT), in its two forms, plus the replay endpoint:
 * <ul>
 *   <li>5a: a POISON message (cannot be parsed) goes to the DLT after 0 retries; retrying
 *       identical bytes can never help.</li>
 *   <li>5b: a TRANSIENT failure that never clears goes to the DLT after exactly N retries.</li>
 * </ul>
 */
class FailureHandlingE2EIT {

    private static final Map<String, String> ADMIN = Map.of("X-Admin-Token", E2EEnvironment.ADMIN_TOKEN);
    private static RedissonClient redisson;

    @BeforeAll
    static void start() {
        E2EEnvironment.ensureStarted();
        Config config = new Config();
        config.useSingleServer().setAddress(E2EEnvironment.redisAddress());
        redisson = Redisson.create(config);
    }

    @AfterAll
    static void stop() {
        redisson.shutdown();
    }

    @Test
    @DisplayName("5a. Poison message -> DLT immediately (0 retries) -> stored, not replayable, discardable")
    void poisonMessageGoesToTheDlt() {
        // Ingestion validates everything, so a poison record can only come from another producer
        // or a bug. We write it to the topic directly, as such a producer would.
        String key = "poison-" + UUID.randomUUID();
        double retriesBefore = processorMetric("retries_total");

        E2EClient.produceRaw("payment-events", key, "{\"eventId\": \"evt_broken\", oops");

        await().atMost(Duration.ofSeconds(30)).until(() ->
                queryLong("SELECT count(*) FROM dead_letter_events WHERE message_key = ?", key) == 1);
        assertThat(queryString("SELECT error_class FROM dead_letter_events WHERE message_key = ?", key))
                .endsWith("PoisonMessageException");
        assertThat(queryString("SELECT source_topic FROM dead_letter_events WHERE message_key = ?", key))
                .isEqualTo("payment-events");
        assertThat(processorMetric("retries_total") - retriesBefore).isZero();

        long id = queryLong("SELECT id FROM dead_letter_events WHERE message_key = ?", key);
        assertThat(E2EClient.post(dlq(id) + "/replay", null, ADMIN).statusCode()).isEqualTo(409);
        assertThat(E2EClient.post(dlq(id) + "/discard", null, ADMIN).statusCode()).isEqualTo(204);
    }

    @Test
    @DisplayName("5b. Persistent transient failure -> DLT after exactly N retries -> replay applies it once")
    void persistentFailureGoesToTheDltAfterNRetriesAndReplayWorks() {
        String paymentId = newPaymentId();
        PaymentWebhookEvent event = event(PAYMENT_SUCCESS, paymentId);
        double retriesBefore = processorMetric("retries_total");

        // A "stuck worker" holds the payment lock, so every attempt times out on Layer 2.
        RLock lock = redisson.getLock("lock:payment:" + paymentId);
        lock.lock(2, TimeUnit.MINUTES);
        try {
            assertThat(sendWebhook(event)).isEqualTo(200);
            await().atMost(Duration.ofSeconds(60)).until(() ->
                    queryLong("SELECT count(*) FROM dead_letter_events WHERE event_id = ?", event.eventId()) == 1);
        } finally {
            lock.unlock();
        }

        assertThat(processorMetric("retries_total") - retriesBefore).isEqualTo(E2EEnvironment.MAX_RETRIES);
        assertThat(queryString("SELECT error_class FROM dead_letter_events WHERE event_id = ?", event.eventId()))
                .endsWith("LockAcquisitionException");
        assertThat(orderStatus(paymentId)).isNull();          // never applied

        long id = queryLong("SELECT id FROM dead_letter_events WHERE event_id = ?", event.eventId());
        HttpResponse<String> list = E2EClient.get(E2EEnvironment.processorUrl() + "/admin/dlq", ADMIN);
        assertThat(json(list).get("items").findValuesAsText("eventId")).contains(event.eventId());

        HttpResponse<String> replay = E2EClient.post(dlq(id) + "/replay", null, ADMIN);
        assertThat(replay.statusCode()).isEqualTo(200);
        assertThat(json(replay).get("outcome").asText()).isEqualTo("APPLIED");
        assertThat(orderStatus(paymentId)).isEqualTo("PAID");

        // Second replay is refused, and a late gateway redelivery is a duplicate: still one update.
        assertThat(E2EClient.post(dlq(id) + "/replay", null, ADMIN).statusCode()).isEqualTo(409);
        double handledBefore = E2EClient.eventsHandled();
        sendWebhook(event);
        IdempotencyE2EIT.awaitHandled(handledBefore, 1);
        assertThat(orderUpdates(paymentId)).isEqualTo(1);
    }

    @Test
    @DisplayName("Contradictory event -> DLT, replay fails with 422 and changes nothing")
    void invalidTransitionIsDeadLetteredAndNotReplayable() {
        String paymentId = newPaymentId();
        sendWebhook(event(PAYMENT_SUCCESS, paymentId));
        await().atMost(Duration.ofSeconds(20)).until(() -> "PAID".equals(orderStatus(paymentId)));
        PaymentWebhookEvent contradicting = event(PAYMENT_FAILED, paymentId);

        sendWebhook(contradicting);

        await().atMost(Duration.ofSeconds(30)).until(() ->
                queryLong("SELECT count(*) FROM dead_letter_events WHERE event_id = ?", contradicting.eventId()) == 1);
        long id = queryLong("SELECT id FROM dead_letter_events WHERE event_id = ?", contradicting.eventId());
        HttpResponse<String> replay = E2EClient.post(dlq(id) + "/replay", null, ADMIN);
        assertThat(replay.statusCode()).isEqualTo(422);
        JsonNode problem = json(replay);
        assertThat(problem.get("detail").asText()).contains("invalid");
        assertThat(orderStatus(paymentId)).isEqualTo("PAID");
        assertThat(orderUpdates(paymentId)).isEqualTo(1);
    }

    @Test
    @DisplayName("Admin API rejects requests without the token")
    void adminApiNeedsToken() {
        assertThat(E2EClient.get(E2EEnvironment.processorUrl() + "/admin/dlq", Map.of()).statusCode()).isEqualTo(401);
    }

    private static String dlq(long id) {
        return E2EEnvironment.processorUrl() + "/admin/dlq/" + id;
    }
}
