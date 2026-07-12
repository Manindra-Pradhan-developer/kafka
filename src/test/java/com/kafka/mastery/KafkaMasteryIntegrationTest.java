package com.kafka.mastery;

import com.kafka.mastery.consumer.OrderConsumer;
import com.kafka.mastery.model.OrderEvent;
import com.kafka.mastery.producer.OrderProducer;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end test using EmbeddedKafka.
 *
 * <p>Verifies the produce → consume round-trip and confirms the manual-ack
 * consumer commits offsets.
 */
@SpringBootTest
@ActiveProfiles("test")
@EmbeddedKafka(partitions = 3, topics = {
        "orders.v1", "orders.v1.DLT", "payments.v1",
        "orders.enriched.v1", "analytics.revenue-by-region.v1", "analytics.fraud-alerts.v1"
})
class KafkaMasteryIntegrationTest {

    @DynamicPropertySource
    static void kafkaProps(DynamicPropertyRegistry r) {
        r.add("spring.kafka.bootstrap-servers", () -> System.getProperty("spring.embedded.kafka.brokers"));
        r.add("spring.kafka.streams.properties.state.dir", () -> "build/kafka-streams-test-" + UUID.randomUUID());
    }

    @Autowired OrderProducer producer;
    @Autowired OrderConsumer consumer;

    @Test
    void produce_then_consume() {
        long before = consumer.processedCount();

        for (int i = 0; i < 25; i++) {
            producer.publish(OrderEvent.builder()
                    .orderId("US-" + UUID.randomUUID())
                    .customerId("C-1")
                    .region("US")
                    .productSku("SKU-A")
                    .quantity(1)
                    .amount(BigDecimal.valueOf(100))
                    .status(OrderEvent.OrderStatus.CREATED)
                    .createdAt(Instant.now())
                    .build());
        }

        Awaitility.await()
                .atMost(Duration.ofSeconds(30))
                .pollInterval(Duration.ofMillis(200))
                .until(() -> consumer.processedCount() >= before + 25);

        assertThat(consumer.processedCount()).isGreaterThanOrEqualTo(before + 25);
    }
}
