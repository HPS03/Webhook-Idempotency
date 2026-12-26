package io.github.hps03.webhook.processor.config;

import io.github.hps03.webhook.processor.exception.InconsistentEventException;
import io.github.hps03.webhook.processor.exception.InvalidTransitionException;
import io.github.hps03.webhook.processor.exception.PoisonMessageException;
import io.github.hps03.webhook.processor.metrics.IdempotencyMetrics;
import org.apache.kafka.common.TopicPartition;
import org.springframework.boot.autoconfigure.kafka.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.util.backoff.FixedBackOff;

import java.util.List;

/**
 * Failure handling for the payment-events consumer.
 *
 * <p><b>Blocking retries with exponential backoff.</b> A failed record is retried in place
 * (1s, 2s, 4s) before moving on. "In place" keeps per-payment ordering: later records on the
 * partition wait. That suits transient failures (lock timeout, DB failover). Errors that can
 * never succeed skip the retries, because retrying them would only stall the partition.
 *
 * <p><b>Then the Dead Letter Topic.</b> After the last retry the record is copied to
 * {@code payment-events.DLT} (same partition number) with headers describing the original
 * topic/partition/offset and the exception. Only after the DLT write succeeds is the offset
 * committed, so a failed record is never just dropped. If the DLT write itself fails, the
 * record is re-seeked and retried.
 */
@Configuration
public class KafkaConsumerConfig {

    /** Deterministic failures: same input, same failure, every time. Straight to the DLT. */
    static final List<Class<? extends Exception>> NON_RETRYABLE = List.of(
            PoisonMessageException.class,
            InvalidTransitionException.class,
            InconsistentEventException.class);

    /** Picked up by Spring Boot and applied to the default listener container factory. */
    @Bean
    DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<?, ?> kafkaTemplate, ProcessorProperties properties,
                                          IdempotencyMetrics metrics) {
        String dlt = properties.kafka().topics().paymentEventsDlt();
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(kafkaTemplate,
                (record, ex) -> new TopicPartition(dlt, record.partition()));

        ProcessorProperties.Retry retry = properties.retry();
        ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(retry.maxRetries());
        backOff.setInitialInterval(retry.initialInterval().toMillis());
        backOff.setMultiplier(retry.multiplier());
        backOff.setMaxInterval(retry.maxInterval().toMillis());

        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, backOff);
        NON_RETRYABLE.forEach(handler::addNotRetryableExceptions);
        // failedDelivery fires for EVERY failed attempt, including the last one and non-retryable
        // ones. Count only attempts that will really be retried, so retries_total means retries.
        handler.setRetryListeners((record, ex, deliveryAttempt) -> {
            if (deliveryAttempt <= retry.maxRetries() && isRetryable(ex)) {
                metrics.retry();
            }
        });
        return handler;
    }

    private static boolean isRetryable(Throwable ex) {
        for (Throwable t = ex; t != null; t = t.getCause()) {
            for (Class<? extends Exception> type : NON_RETRYABLE) {
                if (type.isInstance(t)) {
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * Separate factory for the DLT consumer with an error handler that retries FOREVER.
     * If the DLT consumer used the main handler, a DB outage while storing a dead letter would
     * send the dead letter to the DLT again, in a loop. Here it simply waits for the DB.
     */
    @Bean
    ConcurrentKafkaListenerContainerFactory<Object, Object> dltListenerContainerFactory(
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer, ConsumerFactory<Object, Object> consumerFactory) {
        ConcurrentKafkaListenerContainerFactory<Object, Object> factory = new ConcurrentKafkaListenerContainerFactory<>();
        configurer.configure(factory, consumerFactory);
        factory.setConcurrency(1);
        factory.setCommonErrorHandler(new DefaultErrorHandler(new FixedBackOff(5_000L, FixedBackOff.UNLIMITED_ATTEMPTS)));
        return factory;
    }
}
