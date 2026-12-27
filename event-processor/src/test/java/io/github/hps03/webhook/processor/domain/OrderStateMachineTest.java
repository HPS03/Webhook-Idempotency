package io.github.hps03.webhook.processor.domain;

import io.github.hps03.webhook.common.event.EventType;
import io.github.hps03.webhook.processor.domain.OrderStateMachine.DecisionType;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.assertj.core.api.Assertions.assertThat;

/** Every (state, event) combination: 5 x 4 = 20 rows. */
class OrderStateMachineTest {

    @ParameterizedTest(name = "{0} + {1} -> {2}")
    @CsvSource({
            // current          event              decision
            "CREATED,           PAYMENT_SUCCESS,   APPLY",
            "CREATED,           PAYMENT_FAILED,    APPLY",
            "CREATED,           REFUND_INITIATED,  PREMATURE",       // refund before payment: park
            "CREATED,           REFUND_COMPLETED,  PREMATURE",

            "PAID,              PAYMENT_SUCCESS,   ALREADY_APPLIED",
            "PAID,              PAYMENT_FAILED,    INVALID",         // contradicts history
            "PAID,              REFUND_INITIATED,  APPLY",
            "PAID,              REFUND_COMPLETED,  PREMATURE",

            "REFUND_PENDING,    PAYMENT_SUCCESS,   ALREADY_APPLIED",
            "REFUND_PENDING,    PAYMENT_FAILED,    INVALID",
            "REFUND_PENDING,    REFUND_INITIATED,  ALREADY_APPLIED",
            "REFUND_PENDING,    REFUND_COMPLETED,  APPLY",

            "REFUNDED,          PAYMENT_SUCCESS,   ALREADY_APPLIED",
            "REFUNDED,          PAYMENT_FAILED,    INVALID",
            "REFUNDED,          REFUND_INITIATED,  ALREADY_APPLIED",
            "REFUNDED,          REFUND_COMPLETED,  ALREADY_APPLIED",

            "FAILED,            PAYMENT_SUCCESS,   INVALID",         // success after failure: human review
            "FAILED,            PAYMENT_FAILED,    ALREADY_APPLIED",
            "FAILED,            REFUND_INITIATED,  INVALID",         // nothing to refund
            "FAILED,            REFUND_COMPLETED,  INVALID",
    })
    void decides(OrderStatus current, EventType event, DecisionType expected) {
        assertThat(OrderStateMachine.evaluate(current, event).type()).isEqualTo(expected);
    }
}
