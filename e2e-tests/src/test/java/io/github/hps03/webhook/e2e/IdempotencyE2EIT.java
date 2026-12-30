package io.github.hps03.webhook.e2e;

import io.github.hps03.webhook.common.event.PaymentWebhookEvent;
import io.github.hps03.webhook.common.security.WebhookSignature;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static io.github.hps03.webhook.common.event.EventType.PAYMENT_SUCCESS;
import static io.github.hps03.webhook.common.event.EventType.REFUND_COMPLETED;
import static io.github.hps03.webhook.common.event.EventType.REFUND_INITIATED;
import static io.github.hps03.webhook.e2e.E2EClient.body;
import static io.github.hps03.webhook.e2e.E2EClient.event;
import static io.github.hps03.webhook.e2e.E2EClient.eventsHandled;
import static io.github.hps03.webhook.e2e.E2EClient.newPaymentId;
import static io.github.hps03.webhook.e2e.E2EClient.orderStatus;
import static io.github.hps03.webhook.e2e.E2EClient.orderUpdates;
import static io.github.hps03.webhook.e2e.E2EClient.outboxRows;
import static io.github.hps03.webhook.e2e.E2EClient.processedEvents;
import static io.github.hps03.webhook.e2e.E2EClient.processorMetric;
import static io.github.hps03.webhook.e2e.E2EClient.ingestionMetric;
import static io.github.hps03.webhook.e2e.E2EClient.queryLong;
import static io.github.hps03.webhook.e2e.E2EClient.sendWebhook;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Required scenarios 1, 2, 3, 4 and 6, end to end:
 * signed HTTP -> ingestion -> Kafka -> processor (Redis + Postgres) -> outbox.
 */
class IdempotencyE2EIT {

    @BeforeAll
    static void start() {
        E2EEnvironment.ensureStarted();
    }

    @Test
    @DisplayName("1. Same event sent 10 times sequentially -> exactly 1 order update")
    void sameEventTenTimesSequentially() {
        String paymentId = newPaymentId();
        PaymentWebhookEvent event = event(PAYMENT_SUCCESS, paymentId);
        double handledBefore = eventsHandled();

        for (int i = 0; i < 10; i++) {
            assertThat(sendWebhook(event)).isEqualTo(200);   // ingestion accepts every copy...
        }
        awaitHandled(handledBefore, 10);                      // ...and the processor consumed all 10

        assertThat(orderStatus(paymentId)).isEqualTo("PAID");
        assertThat(orderUpdates(paymentId)).isEqualTo(1);     // ...but the order changed once
        assertThat(processedEvents(paymentId)).isEqualTo(1);
        assertThat(outboxRows(paymentId)).isEqualTo(1);       // and downstream heard about it once
    }

    @Test
    @DisplayName("2. Same event sent 50 times concurrently -> exactly 1 order update")
    void sameEventFiftyTimesConcurrently() throws Exception {
        String paymentId = newPaymentId();
        PaymentWebhookEvent event = event(PAYMENT_SUCCESS, paymentId);
        double handledBefore = eventsHandled();

        ExecutorService pool = Executors.newFixedThreadPool(50);
        try {
            CountDownLatch startGate = new CountDownLatch(1);
            List<Future<Integer>> responses = new ArrayList<>();
            for (int i = 0; i < 50; i++) {
                responses.add(pool.submit(() -> {
                    startGate.await();            // all 50 requests are released at the same instant
                    return sendWebhook(event);
                }));
            }
            startGate.countDown();
            for (Future<Integer> r : responses) {
                assertThat(r.get()).isEqualTo(200);
            }
        } finally {
            pool.shutdownNow();
        }
        awaitHandled(handledBefore, 50);

        assertThat(orderUpdates(paymentId)).isEqualTo(1);
        assertThat(processedEvents(paymentId)).isEqualTo(1);
        assertThat(outboxRows(paymentId)).isEqualTo(1);
    }

    @Test
    @DisplayName("3. Redis flushed mid-test -> the DB constraint still blocks the duplicate")
    void redisFlushedDatabaseStillBlocks() throws Exception {
        String paymentId = newPaymentId();
        PaymentWebhookEvent event = event(PAYMENT_SUCCESS, paymentId);

        sendWebhook(event);
        await().atMost(Duration.ofSeconds(20)).until(() -> "PAID".equals(orderStatus(paymentId)));

        var flush = E2EEnvironment.REDIS.execInContainer("redis-cli", "FLUSHALL");   // Layer 1 forgets everything
        assertThat(flush.getStdout()).contains("OK");
        double dbBlockedBefore = processorMetric("duplicates_blocked_total", "layer", "db");
        double handledBefore = eventsHandled();

        sendWebhook(event);
        awaitHandled(handledBefore, 1);

        assertThat(processorMetric("duplicates_blocked_total", "layer", "db") - dbBlockedBefore).isEqualTo(1);
        assertThat(orderUpdates(paymentId)).isEqualTo(1);
        assertThat(processedEvents(paymentId)).isEqualTo(1);
        assertThat(outboxRows(paymentId)).isEqualTo(1);
    }

    @Test
    @DisplayName("4a. REFUND before PAID -> parked, then correct final state")
    void refundBeforePaidEndsInTheRightState() {
        String paymentId = newPaymentId();

        sendWebhook(event(REFUND_INITIATED, paymentId));
        await().atMost(Duration.ofSeconds(20)).until(() ->
                queryLong("SELECT count(*) FROM parked_events WHERE payment_id = ?", paymentId) == 1);
        assertThat(orderStatus(paymentId)).isEqualTo("CREATED");

        sendWebhook(event(PAYMENT_SUCCESS, paymentId));

        await().atMost(Duration.ofSeconds(20)).until(() -> "REFUND_PENDING".equals(orderStatus(paymentId)));
        assertThat(queryLong("SELECT count(*) FROM parked_events WHERE payment_id = ?", paymentId)).isZero();
        assertThat(orderUpdates(paymentId)).isEqualTo(2);
    }

    @Test
    @DisplayName("4b. Whole lifecycle delivered in reverse order -> REFUNDED")
    void fullyReversedLifecycle() {
        String paymentId = newPaymentId();

        sendWebhook(event(REFUND_COMPLETED, paymentId));
        sendWebhook(event(REFUND_INITIATED, paymentId));
        sendWebhook(event(PAYMENT_SUCCESS, paymentId));

        await().atMost(Duration.ofSeconds(20)).until(() -> "REFUNDED".equals(orderStatus(paymentId)));
        assertThat(orderUpdates(paymentId)).isEqualTo(3);
        assertThat(processedEvents(paymentId)).isEqualTo(3);
        assertThat(outboxRows(paymentId)).isEqualTo(3);
        assertThat(queryLong("SELECT count(*) FROM parked_events WHERE payment_id = ?", paymentId)).isZero();
    }

    @Test
    @DisplayName("6. Invalid HMAC signature -> 401 and the event never reaches Kafka")
    void invalidSignatureIsRejected() {
        String paymentId = newPaymentId();
        PaymentWebhookEvent forged = event(PAYMENT_SUCCESS, paymentId);
        byte[] body = body(forged);
        long now = Instant.now().getEpochSecond();
        double rejectedBefore = ingestionMetric("events_received_total", "outcome", "rejected_signature");

        assertThat(E2EClient.postWebhook(body, WebhookSignature.sign("attacker-secret", now, body))).isEqualTo(401);
        assertThat(E2EClient.postWebhook(body, null)).isEqualTo(401);
        assertThat(E2EClient.postWebhook(body, WebhookSignature.sign(E2EEnvironment.SIGNING_SECRET, now - 600, body)))
                .as("valid signature but 10 minutes old (replay attack)").isEqualTo(401);
        byte[] tampered = E2EClient.utf8(body).replace("49900", "1").getBytes();
        assertThat(E2EClient.postWebhook(tampered, WebhookSignature.sign(E2EEnvironment.SIGNING_SECRET, now, body)))
                .as("signature of the original body, amount changed").isEqualTo(401);

        assertThat(ingestionMetric("events_received_total", "outcome", "rejected_signature") - rejectedBefore).isEqualTo(4);
        List<ConsumerRecord<String, String>> all = E2EClient.readTopic("payment-events", Duration.ofSeconds(15));
        assertThat(all).noneMatch(r -> paymentId.equals(r.key()));
        assertThat(orderStatus(paymentId)).isNull();
    }

    static void awaitHandled(double before, int count) {
        await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(200))
                .until(() -> eventsHandled() - before >= count);
    }
}
