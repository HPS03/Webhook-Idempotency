package io.github.hps03.webhook.ingestion.exception;

import io.github.hps03.webhook.ingestion.security.InvalidSignatureException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.servlet.mvc.method.annotation.ResponseEntityExceptionHandler;

import java.net.URI;

/**
 * Maps exceptions to RFC 9457 "problem+json" responses, in one place.
 *
 * <p>Status codes are chosen for how a gateway reacts to them:
 * <ul>
 *   <li>401: bad signature. Retrying will not help; it is an attack or a misconfiguration.</li>
 *   <li>400: bad payload. Retrying the same bytes will not help either.</li>
 *   <li>503 + Retry-After: our dependency (Kafka) is down. Retrying later WILL help, so we
 *       ask for it; the event is not lost because the gateway still owns it.</li>
 * </ul>
 * Extending {@link ResponseEntityExceptionHandler} gives Spring's own exceptions
 * (415 wrong content type, 405, ...) the same problem+json format.
 */
@RestControllerAdvice
public class GlobalExceptionHandler extends ResponseEntityExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(GlobalExceptionHandler.class);
    private static final String RETRY_AFTER_SECONDS = "5";

    @ExceptionHandler(InvalidSignatureException.class)
    ProblemDetail handleInvalidSignature(InvalidSignatureException e) {
        // Generic message on purpose: do not tell a caller WHICH check failed (wrong secret vs
        // stale timestamp). The precise reason is in our logs and metrics.
        return problem(HttpStatus.UNAUTHORIZED, "invalid-signature", "Invalid webhook signature");
    }

    @ExceptionHandler(InvalidPayloadException.class)
    ProblemDetail handleInvalidPayload(InvalidPayloadException e) {
        ProblemDetail problem = problem(HttpStatus.BAD_REQUEST, "invalid-payload", e.getMessage());
        if (!e.violations().isEmpty()) {
            problem.setProperty("errors", e.violations());
        }
        return problem;
    }

    @ExceptionHandler(EventPublishException.class)
    ResponseEntity<ProblemDetail> handlePublishFailure(EventPublishException e) {
        ProblemDetail problem = problem(HttpStatus.SERVICE_UNAVAILABLE, "temporarily-unavailable",
                "Event could not be stored. Please retry.");
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .header(HttpHeaders.RETRY_AFTER, RETRY_AFTER_SECONDS)
                .body(problem);
    }

    /** Last resort: never leak stack traces or internals to the caller. */
    @ExceptionHandler(Exception.class)
    ProblemDetail handleUnexpected(Exception e) {
        log.error("Unhandled exception", e);
        return problem(HttpStatus.INTERNAL_SERVER_ERROR, "internal-error", "Unexpected error");
    }

    private static ProblemDetail problem(HttpStatus status, String type, String detail) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(status, detail);
        problem.setType(URI.create("urn:problem:webhook:" + type));
        return problem;
    }
}
