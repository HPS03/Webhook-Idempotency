package io.github.hps03.webhook.common.security;

import io.github.hps03.webhook.common.security.WebhookSignature.Result;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

class WebhookSignatureTest {

    private static final String SECRET = "test-secret";
    private static final byte[] BODY = "{\"eventId\":\"evt_1\"}".getBytes(StandardCharsets.UTF_8);
    private static final Instant NOW = Instant.ofEpochSecond(1_700_000_000L);
    private static final Duration TOLERANCE = Duration.ofMinutes(5);

    @Test
    void validSignatureVerifies() {
        String header = WebhookSignature.sign(SECRET, NOW.getEpochSecond(), BODY);
        assertThat(WebhookSignature.verify(SECRET, header, BODY, NOW, TOLERANCE)).isEqualTo(Result.VALID);
    }

    @Test
    void matchesIndependentlyComputedHmac() {
        // Known-answer test computed with: printf '1700000000.{"eventId":"evt_1"}' | openssl dgst -sha256 -hmac test-secret
        String header = WebhookSignature.sign(SECRET, 1_700_000_000L, BODY);
        assertThat(header).isEqualTo("t=1700000000,v1=" + KNOWN_HMAC);
    }

    @Test
    void tamperedBodyIsRejected() {
        String header = WebhookSignature.sign(SECRET, NOW.getEpochSecond(), BODY);
        byte[] tampered = "{\"eventId\":\"evt_2\"}".getBytes(StandardCharsets.UTF_8);
        assertThat(WebhookSignature.verify(SECRET, header, tampered, NOW, TOLERANCE)).isEqualTo(Result.SIGNATURE_MISMATCH);
    }

    @Test
    void wrongSecretIsRejected() {
        String header = WebhookSignature.sign("attacker-secret", NOW.getEpochSecond(), BODY);
        assertThat(WebhookSignature.verify(SECRET, header, BODY, NOW, TOLERANCE)).isEqualTo(Result.SIGNATURE_MISMATCH);
    }

    @Test
    void changingTheTimestampInvalidatesTheSignature() {
        String header = WebhookSignature.sign(SECRET, NOW.getEpochSecond(), BODY)
                .replace("t=" + NOW.getEpochSecond(), "t=" + (NOW.getEpochSecond() + 1));
        assertThat(WebhookSignature.verify(SECRET, header, BODY, NOW, TOLERANCE)).isEqualTo(Result.SIGNATURE_MISMATCH);
    }

    @Test
    void replayOutsideToleranceIsRejected() {
        String header = WebhookSignature.sign(SECRET, NOW.getEpochSecond(), BODY);
        Instant sixMinutesLater = NOW.plus(Duration.ofMinutes(6));
        assertThat(WebhookSignature.verify(SECRET, header, BODY, sixMinutesLater, TOLERANCE))
                .isEqualTo(Result.TIMESTAMP_OUT_OF_TOLERANCE);
    }

    @Test
    void timestampTooFarInTheFutureIsRejected() {
        String header = WebhookSignature.sign(SECRET, NOW.plus(Duration.ofMinutes(6)).getEpochSecond(), BODY);
        assertThat(WebhookSignature.verify(SECRET, header, BODY, NOW, TOLERANCE)).isEqualTo(Result.TIMESTAMP_OUT_OF_TOLERANCE);
    }

    @Test
    void anyMatchingSignatureIsAcceptedForSecretRotation() {
        String newSig = WebhookSignature.sign(SECRET, NOW.getEpochSecond(), BODY);
        String oldSig = WebhookSignature.sign("old-secret", NOW.getEpochSecond(), BODY);
        String header = oldSig + "," + newSig.substring(newSig.indexOf("v1="));
        assertThat(WebhookSignature.verify(SECRET, header, BODY, NOW, TOLERANCE)).isEqualTo(Result.VALID);
    }

    @Test
    void missingAndMalformedHeaders() {
        assertThat(WebhookSignature.verify(SECRET, null, BODY, NOW, TOLERANCE)).isEqualTo(Result.MISSING_HEADER);
        assertThat(WebhookSignature.verify(SECRET, " ", BODY, NOW, TOLERANCE)).isEqualTo(Result.MISSING_HEADER);
        assertThat(WebhookSignature.verify(SECRET, "garbage", BODY, NOW, TOLERANCE)).isEqualTo(Result.MALFORMED_HEADER);
        assertThat(WebhookSignature.verify(SECRET, "t=abc,v1=00", BODY, NOW, TOLERANCE)).isEqualTo(Result.MALFORMED_HEADER);
        assertThat(WebhookSignature.verify(SECRET, "t=1700000000", BODY, NOW, TOLERANCE)).isEqualTo(Result.MALFORMED_HEADER);
        assertThat(WebhookSignature.verify(SECRET, "t=1700000000,v1=not-hex", BODY, NOW, TOLERANCE)).isEqualTo(Result.SIGNATURE_MISMATCH);
    }

    private static final String KNOWN_HMAC = "58dec32c4f451844c4ea3838493066387377d33371a8259907812a47d221e574";
}
