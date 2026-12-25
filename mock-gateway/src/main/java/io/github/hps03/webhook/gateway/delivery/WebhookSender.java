package io.github.hps03.webhook.gateway.delivery;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.hps03.webhook.common.event.PaymentWebhookEvent;
import io.github.hps03.webhook.common.security.WebhookSignature;
import io.github.hps03.webhook.gateway.config.GatewayProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

import java.time.Clock;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Delivers ONE webhook, retrying like a real gateway.
 *
 * <p>Retry policy:
 * <ul>
 *   <li>2xx: delivered, stop.</li>
 *   <li>4xx (except 408/429): the receiver says the request itself is bad. Retrying identical
 *       bytes cannot help, so stop.</li>
 *   <li>5xx, 408, 429, timeouts, connection errors: retry with exponential backoff and full
 *       jitter. Jitter spreads retries out, so thousands of failed webhooks do not hit a
 *       recovering service at the same instant (thundering herd).</li>
 * </ul>
 * Each attempt is re-signed with a fresh timestamp, as Stripe does, so a retry that comes long
 * after the original still passes the receiver's replay-window check. The eventId and body
 * stay identical; that is what makes the retry a duplicate.
 */
@Component
public class WebhookSender {

    private static final Logger log = LoggerFactory.getLogger(WebhookSender.class);
    private static final String WRONG_SECRET = "definitely-not-the-shared-secret";

    private final RestClient restClient;
    private final ObjectMapper objectMapper;
    private final GatewayProperties properties;
    private final Clock clock;
    private final Semaphore inFlight;

    public WebhookSender(RestClient webhookRestClient, ObjectMapper objectMapper, GatewayProperties properties, Clock clock) {
        this.restClient = webhookRestClient;
        this.objectMapper = objectMapper;
        this.properties = properties;
        this.clock = clock;
        this.inFlight = new Semaphore(properties.delivery().maxInFlight());
    }

    /**
     * @param invalidSignature sign with a wrong secret, to demonstrate the receiver's 401
     */
    public DeliveryResult deliver(PaymentWebhookEvent event, boolean invalidSignature, DeliveryStats stats) {
        byte[] body = serialize(event);
        String secret = invalidSignature ? WRONG_SECRET : properties.signingSecret();
        GatewayProperties.Delivery cfg = properties.delivery();

        String lastError = null;
        for (int attempt = 1; attempt <= cfg.maxAttempts(); attempt++) {
            if (attempt > 1) {
                stats.retries.incrementAndGet();
                sleep(backoffMillis(attempt));
            }
            Attempt result = send(body, WebhookSignature.sign(secret, clock.instant().getEpochSecond(), body), stats);
            int status = result.status();
            lastError = result.error() != null ? result.error() : "HTTP " + status;

            if (status >= 200 && status < 300) {
                stats.accepted.incrementAndGet();
                return DeliveryResult.ACCEPTED;
            }
            if (status >= 400 && status < 500 && status != 408 && status != 429) {
                stats.rejected.incrementAndGet();
                return DeliveryResult.REJECTED;
            }
            log.debug("Attempt {} for {} got {}, will retry", attempt, event.eventId(), status);
        }
        stats.failed.incrementAndGet();
        log.warn("Giving up on {} after {} attempts, last error: {}", event.eventId(), cfg.maxAttempts(), lastError);
        return DeliveryResult.FAILED;
    }

    /** status = HTTP status, or -1 for a network error / timeout (then error says which). */
    private record Attempt(int status, String error) {
    }

    private Attempt send(byte[] body, String signature, DeliveryStats stats) {
        inFlight.acquireUninterruptibly();
        try {
            stats.httpRequests.incrementAndGet();
            HttpStatusCode code = restClient.post()
                    .uri(properties.targetUrl())
                    .contentType(MediaType.APPLICATION_JSON)
                    .header(WebhookSignature.HEADER, signature)
                    .body(body)
                    .exchange((request, response) -> response.getStatusCode()); // no exception on 4xx/5xx
            if (code.is2xxSuccessful()) {
                stats.responses2xx.incrementAndGet();
            } else if (code.is4xxClientError()) {
                stats.responses4xx.incrementAndGet();
            } else {
                stats.responses5xx.incrementAndGet();
            }
            return new Attempt(code.value(), null);
        } catch (RestClientException e) {
            stats.networkErrors.incrementAndGet();
            Throwable root = e.getMostSpecificCause();
            String error = root.getClass().getSimpleName() + ": " + root.getMessage();
            log.debug("Network error delivering webhook: {}", error);
            return new Attempt(-1, error);
        } finally {
            inFlight.release();
        }
    }

    /** Exponential backoff with "full jitter": random(0, min(max, initial * 2^(attempt-2))). */
    private long backoffMillis(int attempt) {
        GatewayProperties.Delivery cfg = properties.delivery();
        long exp = cfg.initialBackoff().toMillis() << Math.min(attempt - 2, 20);
        long cap = Math.min(cfg.maxBackoff().toMillis(), exp);
        return ThreadLocalRandom.current().nextLong(cap + 1);
    }

    private byte[] serialize(PaymentWebhookEvent event) {
        try {
            return objectMapper.writeValueAsBytes(event);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot serialise " + event.eventId(), e);
        }
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    public enum DeliveryResult { ACCEPTED, REJECTED, FAILED }
}
