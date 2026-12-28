package io.github.hps03.webhook.processor.messaging;

import io.github.hps03.webhook.processor.deadletter.DeadLetterService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Persists payment-events.DLT into dead_letter_events, where operators can query and replay them.
 * Own consumer group (independent offsets) and own container factory (infinite retry, see
 * KafkaConsumerConfig).
 */
@Component
public class DeadLetterListener {

    private final DeadLetterService deadLetterService;

    public DeadLetterListener(DeadLetterService deadLetterService) {
        this.deadLetterService = deadLetterService;
    }

    @KafkaListener(id = "payment-events-dlt-listener",
            topics = "${app.kafka.topics.payment-events-dlt}",
            groupId = "event-processor-dlt",
            containerFactory = "dltListenerContainerFactory")
    public void onDeadLetter(ConsumerRecord<String, String> record, Acknowledgment ack) {
        deadLetterService.recordFromKafka(record);
        ack.acknowledge();
    }
}
