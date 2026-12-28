package io.github.hps03.webhook.processor.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.hps03.webhook.common.event.PaymentWebhookEvent;
import io.github.hps03.webhook.processor.config.ProcessorProperties;
import io.github.hps03.webhook.processor.domain.OrderStateMachine;
import io.github.hps03.webhook.processor.domain.OrderStateMachine.Decision;
import io.github.hps03.webhook.processor.domain.OrderStatus;
import io.github.hps03.webhook.processor.entity.Order;
import io.github.hps03.webhook.processor.entity.OutboxEvent;
import io.github.hps03.webhook.processor.entity.ParkedEvent;
import io.github.hps03.webhook.processor.exception.InconsistentEventException;
import io.github.hps03.webhook.processor.exception.InvalidTransitionException;
import io.github.hps03.webhook.processor.outbox.OrderStatusChangedEvent;
import io.github.hps03.webhook.processor.repository.DeadLetterEventRepository;
import io.github.hps03.webhook.processor.repository.OrderRepository;
import io.github.hps03.webhook.processor.repository.OutboxEventRepository;
import io.github.hps03.webhook.processor.repository.ParkedEventRepository;
import io.github.hps03.webhook.processor.repository.ProcessedEventRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

/**
 * LAYER 3: the source of truth. Everything here runs in ONE database transaction, so the
 * processed_events row and the order change commit together or not at all. There is no
 * window where the order is updated but the event is not recorded (which would let a retry
 * apply it twice), or the reverse (which would silently lose the event).
 */
@Service
public class OrderEventApplier {

    private static final Logger log = LoggerFactory.getLogger(OrderEventApplier.class);

    private final OrderRepository orders;
    private final ProcessedEventRepository processedEvents;
    private final ParkedEventRepository parkedEvents;
    private final OutboxEventRepository outbox;
    private final DeadLetterEventRepository deadLetters;
    private final ObjectMapper objectMapper;
    private final ProcessorProperties properties;

    public OrderEventApplier(OrderRepository orders, ProcessedEventRepository processedEvents,
                             ParkedEventRepository parkedEvents, OutboxEventRepository outbox,
                             DeadLetterEventRepository deadLetters, ObjectMapper objectMapper,
                             ProcessorProperties properties) {
        this.orders = orders;
        this.processedEvents = processedEvents;
        this.parkedEvents = parkedEvents;
        this.outbox = outbox;
        this.deadLetters = deadLetters;
        this.objectMapper = objectMapper;
        this.properties = properties;
    }

    /** Applies a freshly consumed event. */
    @Transactional
    public ProcessingOutcome apply(PaymentWebhookEvent event) {
        return applyInternal(event, null);
    }

    /** Re-tries a parked event. On success its parked row is deleted in the same transaction. */
    @Transactional
    public ProcessingOutcome applyParked(ParkedEvent parked) {
        return applyInternal(readPayload(parked), parked);
    }

    /** Records a failed parked retry in its own transaction (the failed one rolled back). */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void recordParkedFailure(ParkedEvent parked, String reason) {
        parkedEvents.reschedule(parked.getEventId(), truncate(reason), nextAttempt(parked.getAttempts() + 1));
    }

    /**
     * Gives up on a parked event: moves it to dead_letter_events. Insert and delete are in one
     * transaction, so the event is never in both tables or in neither.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void deadLetterParked(ParkedEvent parked, String errorClass, String reason) {
        deadLetters.insertIfAbsent(parked.getEventId(), parked.getPaymentId(), "parked_events", null, null,
                parked.getPaymentId(), parked.getPayload(), errorClass, truncate(reason));
        parkedEvents.deleteByEventId(parked.getEventId());
    }

    private ProcessingOutcome applyInternal(PaymentWebhookEvent event, ParkedEvent parked) {
        // 1. Make sure the order exists (atomic upsert), then lock its row until commit.
        orders.insertIfAbsent(event.orderId(), event.paymentId(), event.amountMinor(), event.currency());
        Order order = orders.findByPaymentIdForUpdate(event.paymentId())
                .orElseThrow(() -> new InconsistentEventException(
                        "Order " + event.orderId() + " exists but is not linked to payment " + event.paymentId()));

        // 2. Ask the state machine what this event means for the order right now.
        Decision decision = OrderStateMachine.evaluate(order.getStatus(), event.eventType());

        return switch (decision.type()) {
            case APPLY -> {
                // 3. Claim the eventId and change the order in the same transaction.
                if (processedEvents.insertIfAbsent(event.eventId(), event.paymentId(), event.eventType().name()) == 0) {
                    yield ProcessingOutcome.DUPLICATE; // defensive; state + claim disagree only on corrupt data
                }
                OrderStatus previous = order.getStatus();
                order.transitionTo(decision.to());
                orders.saveAndFlush(order); // UPDATE ... WHERE version = ?; flushed now to get the new version
                // Transactional outbox: the outgoing event commits atomically with the state change.
                writeOutbox(order, previous, event);
                deleteParkedRow(parked);
                log.debug("Applied {} {} -> {} for payment {}", event.eventType(), decision.from(), decision.to(), event.paymentId());
                yield ProcessingOutcome.APPLIED;
            }
            case ALREADY_APPLIED -> {
                // Either a redelivery whose Redis key expired or was flushed (insert returns 0:
                // Layer 3 caught the duplicate), or a different eventId describing a transition
                // that already happened (insert returns 1: recorded as processed, no effect).
                int claimed = processedEvents.insertIfAbsent(event.eventId(), event.paymentId(), event.eventType().name());
                deleteParkedRow(parked);
                yield claimed == 0 ? ProcessingOutcome.DUPLICATE : ProcessingOutcome.STALE;
            }
            case PREMATURE -> {
                String reason = "Order is " + order.getStatus() + ", needs " + decision.from();
                if (parked == null) {
                    parkedEvents.insertIfAbsent(event.eventId(), event.paymentId(), event.eventType().name(),
                            writePayload(event), reason, nextAttempt(0));
                } else {
                    parkedEvents.reschedule(parked.getEventId(), reason, nextAttempt(parked.getAttempts() + 1));
                }
                yield ProcessingOutcome.PARKED;
            }
            case INVALID -> throw new InvalidTransitionException(event.eventId(), event.eventType(), order.getStatus());
        };
    }

    private void writeOutbox(Order order, OrderStatus previous, PaymentWebhookEvent cause) {
        UUID id = UUID.randomUUID();
        OrderStatusChangedEvent payload = new OrderStatusChangedEvent(id, order.getId(), order.getPaymentId(),
                previous.name(), order.getStatus().name(), order.getVersion(), order.getAmountMinor(),
                order.getCurrency(), cause.eventId(), order.getUpdatedAt());
        try {
            outbox.save(new OutboxEvent(id, "ORDER", order.getId(), "ORDER_" + order.getStatus().name(),
                    objectMapper.writeValueAsString(payload)));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot serialise outbox payload for " + order.getId(), e);
        }
    }

    private void deleteParkedRow(ParkedEvent parked) {
        if (parked != null) {
            parkedEvents.deleteByEventId(parked.getEventId());
        }
    }

    /** Exponential backoff for the sweeper: initial * 2^attempts, capped. */
    private Instant nextAttempt(int attempts) {
        ProcessorProperties.Parking cfg = properties.parking();
        long delayMs = cfg.initialRetryDelay().toMillis() << Math.min(attempts, 20);
        return Instant.now().plus(Duration.ofMillis(Math.min(delayMs, cfg.maxRetryDelay().toMillis())));
    }

    private String writePayload(PaymentWebhookEvent event) {
        try {
            return objectMapper.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot serialise " + event.eventId(), e);
        }
    }

    private PaymentWebhookEvent readPayload(ParkedEvent parked) {
        try {
            return objectMapper.readValue(parked.getPayload(), PaymentWebhookEvent.class);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Corrupt parked payload for " + parked.getEventId(), e);
        }
    }

    private static String truncate(String s) {
        return s == null ? "unknown" : s.length() > 500 ? s.substring(0, 500) : s;
    }
}
