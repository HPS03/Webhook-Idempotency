package io.github.hps03.webhook.processor.domain;

import io.github.hps03.webhook.common.event.EventType;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.EnumMap;
import java.util.Map;
import java.util.Set;

/**
 * The order state machine, as a pure function: (current state, event) -> decision.
 *
 * <pre>
 *            PAYMENT_SUCCESS         REFUND_INITIATED              REFUND_COMPLETED
 *   CREATED ─────────────────► PAID ──────────────────► REFUND_PENDING ──────────────────► REFUNDED
 *      │
 *      └──── PAYMENT_FAILED ───► FAILED
 * </pre>
 *
 * Each event is a transition {@code from -> to}. Comparing the order's current state with that
 * transition gives four possible decisions:
 * <ul>
 *   <li><b>APPLY</b>: current == from. Do it.</li>
 *   <li><b>PREMATURE</b>: {@code from} is still ahead of us (e.g. REFUND_INITIATED while CREATED).
 *       The event is valid but early, because an earlier event is delayed or reordered. Park it
 *       and retry later; do not fail it.</li>
 *   <li><b>ALREADY_APPLIED</b>: we are already at or past {@code to} (e.g. PAYMENT_SUCCESS while
 *       REFUNDED). The transition already happened, so this is a no-op, not an error.</li>
 *   <li><b>INVALID</b>: contradicts history (e.g. PAYMENT_FAILED on a PAID order, a refund on a
 *       FAILED order). Waiting will never make it valid, so a human must look at it (DLT).</li>
 * </ul>
 * "Ahead" and "past" are just reachability in the graph above.
 */
public final class OrderStateMachine {

    public enum DecisionType { APPLY, PREMATURE, ALREADY_APPLIED, INVALID }

    public record Decision(DecisionType type, OrderStatus from, OrderStatus to) {
    }

    private record Transition(OrderStatus from, OrderStatus to) {
    }

    private static final Map<EventType, Transition> TRANSITIONS = new EnumMap<>(Map.of(
            EventType.PAYMENT_SUCCESS, new Transition(OrderStatus.CREATED, OrderStatus.PAID),
            EventType.PAYMENT_FAILED, new Transition(OrderStatus.CREATED, OrderStatus.FAILED),
            EventType.REFUND_INITIATED, new Transition(OrderStatus.PAID, OrderStatus.REFUND_PENDING),
            EventType.REFUND_COMPLETED, new Transition(OrderStatus.REFUND_PENDING, OrderStatus.REFUNDED)));

    private static final Map<OrderStatus, Set<OrderStatus>> NEXT = new EnumMap<>(Map.of(
            OrderStatus.CREATED, Set.of(OrderStatus.PAID, OrderStatus.FAILED),
            OrderStatus.PAID, Set.of(OrderStatus.REFUND_PENDING),
            OrderStatus.REFUND_PENDING, Set.of(OrderStatus.REFUNDED),
            OrderStatus.FAILED, Set.of(),
            OrderStatus.REFUNDED, Set.of()));

    private OrderStateMachine() {
    }

    public static Decision evaluate(OrderStatus current, EventType eventType) {
        Transition t = TRANSITIONS.get(eventType);
        DecisionType type;
        if (current == t.from()) {
            type = DecisionType.APPLY;
        } else if (reachable(current, t.from())) {
            type = DecisionType.PREMATURE;
        } else if (reachable(t.to(), current)) {
            type = DecisionType.ALREADY_APPLIED;
        } else {
            type = DecisionType.INVALID;
        }
        return new Decision(type, t.from(), t.to());
    }

    /** True if {@code target} can be reached from {@code start} by zero or more transitions. */
    static boolean reachable(OrderStatus start, OrderStatus target) {
        Deque<OrderStatus> queue = new ArrayDeque<>();
        queue.add(start);
        while (!queue.isEmpty()) {
            OrderStatus s = queue.poll();
            if (s == target) {
                return true;
            }
            queue.addAll(NEXT.get(s));
        }
        return false;
    }
}
