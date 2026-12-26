package io.github.hps03.webhook.processor.domain;

/** Order lifecycle. Mirrors the CHECK constraint ck_orders_status in V1__init_schema.sql. */
public enum OrderStatus {
    CREATED,
    PAID,
    FAILED,
    REFUND_PENDING,
    REFUNDED
}
