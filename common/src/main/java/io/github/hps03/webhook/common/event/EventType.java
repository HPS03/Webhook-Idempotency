package io.github.hps03.webhook.common.event;

/**
 * Payment lifecycle events a gateway can deliver.
 *
 * <p>Each type maps to exactly one order-state transition in the event-processor:
 * <pre>
 *   PAYMENT_SUCCESS   : CREATED        -> PAID
 *   PAYMENT_FAILED    : CREATED        -> FAILED
 *   REFUND_INITIATED  : PAID           -> REFUND_PENDING
 *   REFUND_COMPLETED  : REFUND_PENDING -> REFUNDED
 * </pre>
 */
public enum EventType {
    PAYMENT_SUCCESS,
    PAYMENT_FAILED,
    REFUND_INITIATED,
    REFUND_COMPLETED
}
