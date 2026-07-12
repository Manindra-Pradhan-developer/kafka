package com.kafka.mastery.config;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.kafka.transaction.KafkaTransactionManager;

import java.util.HashMap;
import java.util.Map;

/**
 * Dedicated <b>transactional</b> producer factory + KafkaTemplate.
 *
 * <p>Why a second factory? A transactional producer requires a stable
 * {@code transactional.id} prefix. Mixing it with the default non-transactional
 * producer (used by fire-and-forget flows) would force ALL sends to be
 * transactional. Keeping two factories lets us choose per use case.
 *
 * <p>Transactions enable Kafka's <b>exactly-once semantics (EOS)</b>:
 * either all sent messages become visible atomically, or none do — even
 * across multiple topics/partitions.
 */
@Configuration
public class TransactionalProducerConfig {

    /**
     * Primary non-transactional producer factory + template.
     * Named distinctly to avoid conflicting with Spring Boot's auto-configured
     * 'kafkaTemplate' (which is KafkaTemplate<Object,Object>).
     * Marked @Primary so any unqualified KafkaTemplate<String,Object> injection
     * (OrderProducer, DLT recoverer, etc.) gets the non-transactional instance.
     */
    @Bean("primaryProducerFactory")
    @Primary
    public ProducerFactory<String, Object> producerFactory(KafkaProperties bootProps) {
        Map<String, Object> cfg = new HashMap<>(bootProps.buildProducerProperties(null));
        cfg.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,   StringSerializer.class);
        cfg.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        cfg.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        return new DefaultKafkaProducerFactory<>(cfg);
    }

    @Bean("primaryKafkaTemplate")
    @Primary
    public KafkaTemplate<String, Object> kafkaTemplate(
            @org.springframework.beans.factory.annotation.Qualifier("primaryProducerFactory")
            ProducerFactory<String, Object> pf) {
        return new KafkaTemplate<>(pf);
    }

    /** Transactional producer factory dedicated to exactly-once sends. */
    @Bean("txProducerFactory")
    public ProducerFactory<String, Object> txProducerFactory(KafkaProperties bootProps) {
        Map<String, Object> cfg = new HashMap<>(bootProps.buildProducerProperties(null));
        cfg.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,   StringSerializer.class);
        cfg.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        cfg.put(ProducerConfig.ACKS_CONFIG, "all");
        cfg.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);

        DefaultKafkaProducerFactory<String, Object> factory =
                new DefaultKafkaProducerFactory<>(cfg);
        // The transactional.id prefix. Spring appends a unique suffix per producer instance.
        factory.setTransactionIdPrefix("kafka-mastery-tx-");
        return factory;
    }

    /** Template that speaks the transactional protocol. */
    @Bean("txKafkaTemplate")
    public KafkaTemplate<String, Object> txKafkaTemplate(
            @org.springframework.beans.factory.annotation.Qualifier("txProducerFactory")
            ProducerFactory<String, Object> pf) {
        return new KafkaTemplate<>(pf);
    }

    /** Enables @Transactional on service methods that publish to Kafka. */
    @Bean
    public KafkaTransactionManager<String, Object> kafkaTransactionManager(
            @org.springframework.beans.factory.annotation.Qualifier("txProducerFactory")
            ProducerFactory<String, Object> pf) {
        return new KafkaTransactionManager<>(pf);
    }
}
