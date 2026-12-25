package io.github.hps03.webhook.common.security;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;

/**
 * HMAC-SHA256 webhook signatures, modelled on Stripe's scheme.
 *
 * <pre>
 *   Header:          X-Webhook-Signature: t=1700000000,v1=5257a869e7ecebeda32affa62cdca3fa51cad7e77a0e56ff536d0ce8e108d8bd
 *   Signed content:  "{t}.{raw request body bytes}"
 * </pre>
 *
 * <p>Design decisions (each one blocks a specific attack):
 * <ul>
 *   <li><b>HMAC, not a plain hash:</b> only someone holding the shared secret can produce a
 *       valid signature, so a forged "PAYMENT_SUCCESS" from the internet is rejected.</li>
 *   <li><b>Sign the raw bytes</b> exactly as received, never re-serialised JSON. Re-serialising
 *       can reorder keys or change whitespace and break verification.</li>
 *   <li><b>Timestamp inside the signed content</b> plus a tolerance window: an attacker who
 *       captures a valid request cannot replay it later, and cannot change {@code t} without
 *       invalidating the signature.</li>
 *   <li><b>Constant-time comparison</b> ({@link MessageDigest#isEqual}): a normal
 *       {@code equals} returns early at the first differing byte, and that timing difference
 *       can leak the expected signature byte by byte.</li>
 *   <li><b>Multiple {@code v1} values</b> are accepted, so the secret can be rotated without
 *       downtime: the sender signs with old and new secrets during the switch-over.</li>
 * </ul>
 *
 * <p>Stateless and thread-safe: a new {@link Mac} is created per call because {@code Mac} itself
 * is not thread-safe.
 */
public final class WebhookSignature {

    public static final String HEADER = "X-Webhook-Signature";

    private static final String ALGORITHM = "HmacSHA256";
    private static final String TIMESTAMP_KEY = "t";
    private static final String SIGNATURE_KEY = "v1";
    private static final HexFormat HEX = HexFormat.of();

    private WebhookSignature() {
    }

    /** Builds the full header value, e.g. {@code t=1700000000,v1=ab12...}. */
    public static String sign(String secret, long timestampSeconds, byte[] body) {
        return TIMESTAMP_KEY + "=" + timestampSeconds + "," + SIGNATURE_KEY + "=" + HEX.formatHex(hmac(secret, timestampSeconds, body));
    }

    /**
     * Verifies a signature header against the raw body.
     *
     * @param now       injected rather than read from the system clock, so tests can control it
     * @param tolerance max allowed age (or clock skew into the future) of the signed timestamp
     */
    public static Result verify(String secret, String header, byte[] body, Instant now, Duration tolerance) {
        if (header == null || header.isBlank()) {
            return Result.MISSING_HEADER;
        }

        Long timestamp = null;
        List<String> signatures = new ArrayList<>();
        for (String part : header.split(",")) {
            int eq = part.indexOf('=');
            if (eq <= 0) {
                return Result.MALFORMED_HEADER;
            }
            String key = part.substring(0, eq).trim();
            String value = part.substring(eq + 1).trim();
            if (TIMESTAMP_KEY.equals(key)) {
                try {
                    timestamp = Long.parseLong(value);
                } catch (NumberFormatException e) {
                    return Result.MALFORMED_HEADER;
                }
            } else if (SIGNATURE_KEY.equals(key)) {
                signatures.add(value);
            }
            // Unknown keys (future schemes like v2) are ignored for forward compatibility.
        }
        if (timestamp == null || signatures.isEmpty()) {
            return Result.MALFORMED_HEADER;
        }

        // Replay protection: reject timestamps too far in the past OR the future.
        long ageSeconds = Math.abs(now.getEpochSecond() - timestamp);
        if (ageSeconds > tolerance.toSeconds()) {
            return Result.TIMESTAMP_OUT_OF_TOLERANCE;
        }

        byte[] expected = hmac(secret, timestamp, body);
        for (String candidate : signatures) {
            byte[] provided;
            try {
                provided = HEX.parseHex(candidate);
            } catch (IllegalArgumentException e) {
                continue; // not valid hex -> cannot match
            }
            if (MessageDigest.isEqual(expected, provided)) {
                return Result.VALID;
            }
        }
        return Result.SIGNATURE_MISMATCH;
    }

    private static byte[] hmac(String secret, long timestampSeconds, byte[] body) {
        try {
            Mac mac = Mac.getInstance(ALGORITHM);
            mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), ALGORITHM));
            mac.update((timestampSeconds + ".").getBytes(StandardCharsets.UTF_8));
            return mac.doFinal(body);
        } catch (GeneralSecurityException e) {
            // HmacSHA256 is mandatory in every JRE, so this means a broken runtime.
            throw new IllegalStateException("HmacSHA256 unavailable", e);
        }
    }

    public enum Result {
        VALID,
        MISSING_HEADER,
        MALFORMED_HEADER,
        TIMESTAMP_OUT_OF_TOLERANCE,
        SIGNATURE_MISMATCH;

        public boolean isValid() {
            return this == VALID;
        }
    }
}
