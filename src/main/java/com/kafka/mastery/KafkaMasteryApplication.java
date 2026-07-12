package com.kafka.mastery;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.annotation.EnableKafkaStreams;

/**
 * Kafka Mastery — Real-Time Order Processing Pipeline.
 *
 * <p>Demonstrates every major Kafka concept in a single, runnable Spring Boot app:
 * <ul>
 *   <li>Idempotent + transactional producers (exactly-once)</li>
 *   <li>Manual-ack, batch, concurrent, and DLT consumers</li>
 *   <li>Kafka Streams: stateless, stateful, windowed, joins, interactive queries</li>
 *   <li>Non-blocking retries via {@code @RetryableTopic}</li>
 *   <li>Custom partitioner, rebalance listener, backpressure via pause/resume</li>
 *   <li>Prometheus metrics + consumer lag observability</li>
 * </ul>
 */
@SpringBootApplication
@EnableKafka           // enables @KafkaListener detection
@EnableKafkaStreams    // enables Kafka Streams StreamsBuilderFactoryBean
public class KafkaMasteryApplication {

    public static void main(String[] args) {
        SpringApplication.run(KafkaMasteryApplication.class, args);
    }
}
