package io.github.hps03.webhook.processor.exception;

import io.github.hps03.webhook.common.event.EventType;
import io.github.hps03.webhook.processor.domain.OrderStatus;

/**
 * The event contradicts the order's history (e.g. PAYMENT_FAILED on a PAID order). Waiting will
 * never make it valid, so it is NOT retryable and needs a human (DLT).
 * Unlike a PREMATURE event, which is valid but early and gets parked.
 */
public class InvalidTransitionException extends RuntimeException {
    public InvalidTransitionException(String eventId, EventType type, OrderStatus current) {
        super("Event " + eventId + " (" + type + ") is invalid for an order in state " + current);
    }
}
