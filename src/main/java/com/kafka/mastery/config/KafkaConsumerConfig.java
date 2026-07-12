package com.kafka.mastery.config;

import com.kafka.mastery.model.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.TopicPartition;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;

import java.util.HashMap;
import java.util.Map;

/**
 * Custom {@link ConcurrentKafkaListenerContainerFactory} beans.
 *
 * <p>The Spring Boot auto-configured factory (bean name {@code kafkaListenerContainerFactory})
 * handles the generic {@code @KafkaListener} use case using values from
 * application.yml. Here we expose additional factories for:
 * <ul>
 *   <li><b>batchListenerContainerFactory</b> — enables {@code List<ConsumerRecord>} handlers.</li>
 *   <li><b>orderListenerContainerFactory</b> — typed OrderEvent + DLT retry policy.</li>
 * </ul>
 */
@Slf4j
@Configuration
public class KafkaConsumerConfig {

    // -----------------------------------------------------------------
    // Consumer factory for OrderEvent (typed + robust deserializer)
    // -----------------------------------------------------------------
    @Bean
    public ConsumerFactory<String, OrderEvent> orderConsumerFactory(KafkaProperties bootProps) {
        Map<String, Object> cfg = new HashMap<>(bootProps.buildConsumerProperties(null));
        cfg.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                org.apache.kafka.common.serialization.StringDeserializer.class);
        cfg.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                ErrorHandlingDeserializer.class);
        cfg.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS,
                JsonDeserializer.class.getName());
        cfg.put(JsonDeserializer.VALUE_DEFAULT_TYPE, OrderEvent.class.getName());
        cfg.put(JsonDeserializer.TRUSTED_PACKAGES,   "com.kafka.mastery.model");
        cfg.put(JsonDeserializer.USE_TYPE_INFO_HEADERS, false);
        return new DefaultKafkaConsumerFactory<>(cfg);
    }

    // -----------------------------------------------------------------
    // Container factory WITH retry + Dead Letter Topic recovery
    // -----------------------------------------------------------------
    @Bean("orderListenerContainerFactory")
    public ConcurrentKafkaListenerContainerFactory<String, OrderEvent> orderListenerContainerFactory(
            ConsumerFactory<String, OrderEvent> orderConsumerFactory,
            KafkaTemplate<String, Object> kafkaTemplate,
            AppKafkaProperties app) {

        ConcurrentKafkaListenerContainerFactory<String, OrderEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(orderConsumerFactory);
        factory.setConcurrency(3);   // 3 consumer threads per instance
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        factory.getContainerProperties().setPollTimeout(3000);

        // ----- DLT recoverer: on final failure, republish to <topic>.DLT -----
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
                kafkaTemplate,
                (record, ex) -> new TopicPartition(app.getTopics().getOrdersDlt(), record.partition() % 2));

        // ----- Exponential back-off: 500ms -> 1s -> 2s -> 4s (max 4 retries) -----
        ExponentialBackOffWithMaxRetries backoff = new ExponentialBackOffWithMaxRetries(4);
        backoff.setInitialInterval(500L);
        backoff.setMultiplier(2.0);
        backoff.setMaxInterval(5_000L);

        DefaultErrorHandler errorHandler = new DefaultErrorHandler(recoverer, backoff);
        // Some exceptions should NOT be retried (bad data => straight to DLT).
        errorHandler.addNotRetryableExceptions(IllegalArgumentException.class);
        errorHandler.setRetryListeners((record, ex, deliveryAttempt) ->
                log.warn("Retry #{} for offset={} due to {}", deliveryAttempt, record.offset(),
                        ex.getClass().getSimpleName()));

        factory.setCommonErrorHandler(errorHandler);
        return factory;
    }

    // -----------------------------------------------------------------
    // BATCH consumer factory — for high-throughput bulk pipelines
    // -----------------------------------------------------------------
    @Bean("batchListenerContainerFactory")
    public ConcurrentKafkaListenerContainerFactory<String, OrderEvent> batchListenerContainerFactory(
            ConsumerFactory<String, OrderEvent> orderConsumerFactory) {

        ConcurrentKafkaListenerContainerFactory<String, OrderEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(orderConsumerFactory);
        factory.setBatchListener(true);                 // <-- key line
        factory.setConcurrency(2);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);
        return factory;
    }
}
