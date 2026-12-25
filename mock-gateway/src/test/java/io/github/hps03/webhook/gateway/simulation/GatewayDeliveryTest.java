package io.github.hps03.webhook.gateway.simulation;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.hps03.webhook.common.event.EventType;
import io.github.hps03.webhook.common.event.PaymentWebhookEvent;
import io.github.hps03.webhook.gateway.api.dto.SimulationStatusResponse;
import io.github.hps03.webhook.gateway.delivery.DeliveryStats;
import io.github.hps03.webhook.gateway.delivery.WebhookSender;
import io.github.hps03.webhook.gateway.delivery.WebhookSender.DeliveryResult;
import io.github.hps03.webhook.gateway.scenario.PaymentScenarioGenerator;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/** The real gateway (Spring context, HTTP client, retries, simulator) against a stub receiver. */
@SpringBootTest(properties = {
        "gateway.signing-secret=" + GatewayDeliveryTest.SECRET,
        "gateway.delivery.initial-backoff=5ms",
        "gateway.delivery.max-backoff=20ms",
        "gateway.faults.max-retry-delay=100ms"
})
@AutoConfigureMockMvc
class GatewayDeliveryTest {

    static final String SECRET = "gateway-test-secret";
    static final StubReceiver RECEIVER;

    static {
        try {
            RECEIVER = new StubReceiver(SECRET);
        } catch (IOException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    @DynamicPropertySource
    static void target(DynamicPropertyRegistry registry) {
        registry.add("gateway.target-url", RECEIVER::url);
    }

    @AfterAll
    static void stop() {
        RECEIVER.close();
    }

    @Autowired WebhookSender sender;
    @Autowired SimulationService simulationService;
    @Autowired PaymentScenarioGenerator generator;
    @Autowired ObjectMapper objectMapper;
    @Autowired MockMvc mockMvc;

    @BeforeEach
    void reset() {
        RECEIVER.reset();
    }

    @Test
    void retriesOn5xxThenSucceedsWithTheSameEventId() throws Exception {
        RECEIVER.respondWith(n -> n <= 2 ? 503 : 200);
        DeliveryStats stats = new DeliveryStats();

        DeliveryResult result = sender.deliver(event(), false, stats);

        assertThat(result).isEqualTo(DeliveryResult.ACCEPTED);
        assertThat(RECEIVER.received()).hasSize(3).allSatisfy(r -> assertThat(r.signatureValid()).isTrue());
        assertThat(RECEIVER.received().stream().map(r -> eventId(r.body())).distinct()).hasSize(1);
        assertThat(stats.snapshot().retries()).isEqualTo(2);
    }

    @Test
    void doesNotRetryA4xx() {
        RECEIVER.respondWith(n -> 400);
        DeliveryStats stats = new DeliveryStats();

        assertThat(sender.deliver(event(), false, stats)).isEqualTo(DeliveryResult.REJECTED);
        assertThat(RECEIVER.received()).hasSize(1);
    }

    @Test
    void givesUpAfterMaxAttempts() {
        RECEIVER.respondWith(n -> 500);
        assertThat(sender.deliver(event(), false, new DeliveryStats())).isEqualTo(DeliveryResult.FAILED);
        assertThat(RECEIVER.received()).hasSize(5);
    }

    @Test
    void invalidSignatureModeProducesASignatureTheReceiverRejects() {
        sender.deliver(event(), true, new DeliveryStats());
        assertThat(RECEIVER.received()).singleElement().satisfies(r -> assertThat(r.signatureValid()).isFalse());
    }

    @Test
    void manualConcurrentDeliverySendsIdenticalCopiesAtOnce() throws Exception {
        mockMvc.perform(post("/deliveries").contentType(MediaType.APPLICATION_JSON).content("""
                        {"eventType":"PAYMENT_SUCCESS","eventId":"evt_same","paymentId":"pay_1","copies":50,"concurrent":true}"""))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.stats.deliveriesAccepted").value(50));

        assertThat(RECEIVER.received()).hasSize(50)
                .allSatisfy(r -> assertThat(eventId(r.body())).isEqualTo("evt_same"));
        // Released through a start gate: all 50 arrive within a short window.
        List<Instant> times = RECEIVER.received().stream().map(StubReceiver.Received::at).sorted().toList();
        assertThat(Duration.between(times.getFirst(), times.getLast())).isLessThan(Duration.ofSeconds(2));
    }

    @Test
    void simulationDeliversEveryPlannedRequestAndEveryUniqueEventAtLeastOnce() throws Exception {
        String location = mockMvc.perform(post("/simulations").contentType(MediaType.APPLICATION_JSON).content("""
                        {"payments":200,"duplicatePercent":30,"outOfOrderPercent":20,
                         "concurrentDuplicatePercent":10,"concurrentCopies":4,"seed":42}"""))
                .andExpect(status().isAccepted())
                .andExpect(header().exists("Location"))
                .andReturn().getResponse().getHeader("Location");

        String id = location.substring(location.lastIndexOf('/') + 1);
        await().atMost(Duration.ofSeconds(30))
                .until(() -> simulationService.get(id).state() != SimulationRun.State.RUNNING);

        SimulationStatusResponse s = simulationService.get(id).toResponse();
        assertThat(s.state()).isEqualTo(SimulationRun.State.COMPLETED);
        assertThat(s.planned().delayedDuplicates()).isPositive();
        assertThat(s.planned().concurrentBursts()).isPositive();
        assertThat(s.planned().reorderedPayments()).isPositive();
        assertThat(s.expectedFinalStates().values().stream().mapToLong(Long::longValue).sum()).isEqualTo(200);

        // Exactly the planned number of HTTP requests reached the receiver, all correctly signed.
        assertThat(RECEIVER.received()).hasSize((int) s.planned().totalDeliveries());
        assertThat(RECEIVER.received()).allSatisfy(r -> assertThat(r.signatureValid()).isTrue());
        assertThat(s.delivery().deliveriesAccepted()).isEqualTo(s.planned().totalDeliveries());

        // Duplicates share eventIds: unique ids received == unique events generated.
        Set<String> uniqueIds = RECEIVER.received().stream().map(r -> eventId(r.body())).collect(Collectors.toSet());
        assertThat(uniqueIds).hasSize((int) s.planned().uniqueEvents());
        assertThat(s.planned().totalDeliveries()).isGreaterThan(s.planned().uniqueEvents());
    }

    @Test
    void invalidSimulationRequestIsRejectedWithFieldErrors() throws Exception {
        mockMvc.perform(post("/simulations").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"payments\":0,\"duplicatePercent\":150}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errors.length()").value(2));
    }

    @Test
    void unknownSimulationIs404() throws Exception {
        mockMvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get("/simulations/nope"))
                .andExpect(status().isNotFound());
    }

    // ------------------------------------------------------------------ helpers

    private PaymentWebhookEvent event() {
        return generator.event(EventType.PAYMENT_SUCCESS, "pay_t", "ord_t", 100, Instant.now());
    }

    private String eventId(String body) {
        try {
            return objectMapper.readTree(body).get("eventId").asText();
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }
}
