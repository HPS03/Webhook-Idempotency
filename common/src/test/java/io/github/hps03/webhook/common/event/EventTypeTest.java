package io.github.hps03.webhook.common.event;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class EventTypeTest {

    @Test
    void containsTheFourGatewayEventTypes() {
        assertThat(EventType.values()).containsExactly(
                EventType.PAYMENT_SUCCESS,
                EventType.PAYMENT_FAILED,
                EventType.REFUND_INITIATED,
                EventType.REFUND_COMPLETED);
    }
}
