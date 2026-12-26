package io.github.hps03.webhook.ingestion.api;

import io.github.hps03.webhook.common.event.PaymentWebhookEvent;
import io.github.hps03.webhook.common.security.WebhookSignature;
import io.github.hps03.webhook.ingestion.api.dto.WebhookAckResponse;
import io.github.hps03.webhook.ingestion.service.WebhookIngestionService;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * HTTP edge. Thin by design: no logic, just delegates to the service.
 * Error responses are produced centrally by {@code GlobalExceptionHandler}.
 */
@RestController
@RequestMapping("/webhooks")
public class WebhookController {

    private final WebhookIngestionService ingestionService;

    public WebhookController(WebhookIngestionService ingestionService) {
        this.ingestionService = ingestionService;
    }

    /**
     * The body is taken as raw {@code byte[]}: the HMAC must be computed over the exact bytes
     * the gateway signed, not over JSON that Jackson parsed and re-serialised.
     * The header is optional at the binding level so that a missing header produces our
     * uniform 401 instead of Spring's generic 400.
     */
    @PostMapping(path = "/payments", consumes = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<WebhookAckResponse> receivePaymentWebhook(
            @RequestHeader(name = WebhookSignature.HEADER, required = false) String signature,
            @RequestBody(required = false) byte[] rawBody) {
        PaymentWebhookEvent event = ingestionService.ingest(signature, rawBody == null ? new byte[0] : rawBody);
        return ResponseEntity.ok(WebhookAckResponse.accepted(event.eventId()));
    }
}
