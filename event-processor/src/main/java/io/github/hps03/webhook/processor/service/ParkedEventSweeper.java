package io.github.hps03.webhook.processor.service;

import io.github.hps03.webhook.processor.config.ProcessorProperties;
import io.github.hps03.webhook.processor.repository.ParkedEventRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.domain.PageRequest;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;

/**
 * Safety net for parked events. Normally a parked event is retried right after its
 * predecessor is applied. This sweeper covers the rest: the instance crashed between commit
 * and drain, or a predecessor never arrived. After app.parking.max-attempts the event is moved
 * to the dead-letter table (see IdempotentEventProcessor#drainParked).
 */
@Component
public class ParkedEventSweeper {

    private static final Logger log = LoggerFactory.getLogger(ParkedEventSweeper.class);

    private final ParkedEventRepository parkedEvents;
    private final IdempotentEventProcessor processor;
    private final ProcessorProperties properties;

    public ParkedEventSweeper(ParkedEventRepository parkedEvents, IdempotentEventProcessor processor,
                              ProcessorProperties properties) {
        this.parkedEvents = parkedEvents;
        this.processor = processor;
        this.properties = properties;
    }

    @Scheduled(fixedDelayString = "${app.parking.sweep-interval}", initialDelayString = "${app.parking.sweep-interval}")
    public void sweep() {
        List<String> due = parkedEvents.findDuePaymentIds(Instant.now(),
                PageRequest.of(0, properties.parking().sweepBatchSize()));
        for (String paymentId : due) {
            try {
                processor.retryParked(paymentId);
            } catch (RuntimeException e) {
                log.warn("Sweep of payment {} failed: {}", paymentId, e.getMessage());
            }
        }
    }
}
