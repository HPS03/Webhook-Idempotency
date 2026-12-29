package io.github.hps03.webhook.processor.service;

import io.github.hps03.webhook.processor.api.dto.OrderView;
import io.github.hps03.webhook.processor.api.dto.ProcessingStatsView;
import io.github.hps03.webhook.processor.entity.Order;
import io.github.hps03.webhook.processor.exception.OrderNotFoundException;
import io.github.hps03.webhook.processor.repository.OrderRepository;
import io.github.hps03.webhook.processor.repository.ParkedEventRepository;
import io.github.hps03.webhook.processor.repository.ProcessedEventRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Map;
import java.util.TreeMap;

@Service
@Transactional(readOnly = true)
public class OrderQueryService {

    private final OrderRepository orders;
    private final ProcessedEventRepository processedEvents;
    private final ParkedEventRepository parkedEvents;

    public OrderQueryService(OrderRepository orders, ProcessedEventRepository processedEvents,
                             ParkedEventRepository parkedEvents) {
        this.orders = orders;
        this.processedEvents = processedEvents;
        this.parkedEvents = parkedEvents;
    }

    public OrderView byPaymentId(String paymentId) {
        Order o = orders.findByPaymentId(paymentId).orElseThrow(() -> new OrderNotFoundException(paymentId));
        return new OrderView(o.getId(), o.getPaymentId(), o.getStatus(), o.getAmountMinor(), o.getCurrency(),
                o.getVersion(), o.getCreatedAt(), o.getUpdatedAt(),
                processedEvents.findByPaymentIdOrderByProcessedAtAsc(paymentId).stream()
                        .map(p -> new OrderView.ProcessedEventView(p.getEventId(), p.getEventType(), p.getProcessedAt()))
                        .toList(),
                parkedEvents.findByPaymentIdOrderByParkedAtAsc(paymentId).stream()
                        .map(p -> new OrderView.ParkedEventView(p.getEventId(), p.getEventType(), p.getReason(),
                                p.getAttempts(), p.getNextAttemptAt()))
                        .toList());
    }

    public ProcessingStatsView stats() {
        Map<String, Long> byStatus = new TreeMap<>();
        orders.countByStatus().forEach(c -> byStatus.put(c.getStatus().name(), c.getCount()));
        return new ProcessingStatsView(byStatus, orders.count(), processedEvents.count(), parkedEvents.count());
    }
}
