package io.github.hps03.webhook.ingestion.api;

import io.github.hps03.webhook.common.event.EventType;
import io.github.hps03.webhook.common.event.PaymentWebhookEvent;
import io.github.hps03.webhook.common.security.WebhookSignature;
import io.github.hps03.webhook.ingestion.exception.EventPublishException;
import io.github.hps03.webhook.ingestion.messaging.PaymentEventPublisher;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;

import java.nio.charset.StandardCharsets;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Full HTTP path (controller -> service -> verifier -> parser -> exception handler) with the
 * real Spring context. Only the Kafka publisher is mocked, so no broker is needed.
 */
@SpringBootTest(properties = "webhook.signing-secret=" + WebhookControllerTest.SECRET)
@AutoConfigureMockMvc
class WebhookControllerTest {

    static final String SECRET = "controller-test-secret";
    private static final String URL = "/webhooks/payments";

    @Autowired
    MockMvc mockMvc;

    @MockitoBean
    PaymentEventPublisher publisher;

    @Test
    void validSignedWebhookIsAcceptedAndPublished() throws Exception {
        String body = validJson("evt_100");

        send(body, sign(body)).andExpect(status().isOk())
                .andExpect(jsonPath("$.eventId").value("evt_100"))
                .andExpect(jsonPath("$.status").value("ACCEPTED"));

        ArgumentCaptor<PaymentWebhookEvent> captor = ArgumentCaptor.forClass(PaymentWebhookEvent.class);
        verify(publisher).publish(captor.capture());
        PaymentWebhookEvent event = captor.getValue();
        assertThat(event.eventId()).isEqualTo("evt_100");
        assertThat(event.eventType()).isEqualTo(EventType.PAYMENT_SUCCESS);
        assertThat(event.paymentId()).isEqualTo("pay_1");
        assertThat(event.amountMinor()).isEqualTo(49_900L);
        assertThat(event.occurredAt()).isEqualTo(Instant.parse("2026-10-19T10:15:30Z"));
    }

    @Test
    void missingSignatureIsRejectedWith401() throws Exception {
        send(validJson("evt_1"), null)
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.type").value("urn:problem:webhook:invalid-signature"));
        verifyNoInteractions(publisher);
    }

    @Test
    void signatureWithWrongSecretIsRejectedWith401() throws Exception {
        String body = validJson("evt_1");
        String forged = WebhookSignature.sign("attacker-secret", Instant.now().getEpochSecond(), bytes(body));
        send(body, forged).andExpect(status().isUnauthorized());
        verifyNoInteractions(publisher);
    }

    @Test
    void tamperedBodyIsRejectedWith401() throws Exception {
        String original = validJson("evt_1");
        String signature = sign(original);
        String tampered = original.replace("49900", "1");   // attacker changes the amount
        send(tampered, signature).andExpect(status().isUnauthorized());
        verifyNoInteractions(publisher);
    }

    @Test
    void replayedOldSignatureIsRejectedWith401() throws Exception {
        String body = validJson("evt_1");
        long tenMinutesAgo = Instant.now().minusSeconds(600).getEpochSecond();
        send(body, WebhookSignature.sign(SECRET, tenMinutesAgo, bytes(body))).andExpect(status().isUnauthorized());
        verifyNoInteractions(publisher);
    }

    @Test
    void signatureIsCheckedBeforeThePayloadIsParsed() throws Exception {
        // Garbage body + no signature -> 401, not 400: we never parse unauthenticated input.
        send("{not json", null).andExpect(status().isUnauthorized());
    }

    @Test
    void invalidFieldsAreRejectedWith400AndListed() throws Exception {
        String body = """
                {"eventId":"evt_1","eventType":"PAYMENT_SUCCESS","paymentId":"","orderId":"ord_1",
                 "amountMinor":-5,"currency":"rupees","occurredAt":"2026-10-19T10:15:30Z"}""";
        send(body, sign(body))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.type").value("urn:problem:webhook:invalid-payload"))
                .andExpect(jsonPath("$.errors.length()").value(3))
                .andExpect(jsonPath("$.errors[0].field").value("amountMinor"))
                .andExpect(jsonPath("$.errors[1].field").value("currency"))
                .andExpect(jsonPath("$.errors[2].field").value("paymentId"));
        verify(publisher, never()).publish(any());
    }

    @Test
    void unknownEventTypeIsRejectedWith400() throws Exception {
        String body = validJson("evt_1").replace("PAYMENT_SUCCESS", "PAYMENT_MAYBE");
        send(body, sign(body))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errors[0].field").value("eventType"));
    }

    @Test
    void malformedJsonIsRejectedWith400() throws Exception {
        String body = "{\"eventId\": ";
        send(body, sign(body)).andExpect(status().isBadRequest());
    }

    @Test
    void kafkaFailureReturns503WithRetryAfterSoTheGatewayRetries() throws Exception {
        doThrow(new EventPublishException("broker down", null)).when(publisher).publish(any());
        String body = validJson("evt_1");
        send(body, sign(body))
                .andExpect(status().isServiceUnavailable())
                .andExpect(header().string("Retry-After", "5"));
    }

    @Test
    void nonJsonContentTypeIsRejectedWith415() throws Exception {
        mockMvc.perform(post(URL).contentType(MediaType.TEXT_PLAIN).content("hello"))
                .andExpect(status().isUnsupportedMediaType());
    }

    // ------------------------------------------------------------------ helpers

    private ResultActions send(String body, String signature) throws Exception {
        var request = post(URL).contentType(MediaType.APPLICATION_JSON).content(bytes(body));
        if (signature != null) {
            request.header(WebhookSignature.HEADER, signature);
        }
        return mockMvc.perform(request);
    }

    private static String sign(String body) {
        return WebhookSignature.sign(SECRET, Instant.now().getEpochSecond(), bytes(body));
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static String validJson(String eventId) {
        return """
                {"eventId":"%s","eventType":"PAYMENT_SUCCESS","paymentId":"pay_1","orderId":"ord_1",
                 "amountMinor":49900,"currency":"INR","occurredAt":"2026-10-19T10:15:30Z"}""".formatted(eventId);
    }
}
