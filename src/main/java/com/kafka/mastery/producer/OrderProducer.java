package com.kafka.mastery.producer;

import com.kafka.mastery.config.AppKafkaProperties;
import com.kafka.mastery.model.OrderEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/**
 * <b>Async, non-blocking</b> producer for OrderEvents.
 *
 * <p>Design highlights:
 * <ul>
 *   <li>Uses {@code CompletableFuture} — the modern API since Spring Kafka 3.x
 *       (previously {@code ListenableFuture}).</li>
 *   <li>Attaches a correlation-id header for distributed tracing.</li>
 *   <li>Chooses the KEY as {@code orderId} → all events for an order land on the
 *       same partition and are therefore processed in strict order.</li>
 *   <li>Idempotence + acks=all comes from application.yml — no duplicates on retry.</li>
 * </ul>
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class OrderProducer {

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final AppKafkaProperties props;

    /** Fire-and-forget with a callback for observability. */
    public CompletableFuture<SendResult<String, Object>> publish(OrderEvent order) {

        String topic = props.getTopics().getOrders();
        String key   = order.getOrderId();

        ProducerRecord<String, Object> record = new ProducerRecord<>(topic, null, key, order);
        record.headers()
              .add(new RecordHeader("x-correlation-id",
                      UUID.randomUUID().toString().getBytes(StandardCharsets.UTF_8)))
              .add(new RecordHeader("x-region",
                      order.getRegion().getBytes(StandardCharsets.UTF_8)))
              .add(new RecordHeader("x-source", "order-service".getBytes(StandardCharsets.UTF_8)));

        CompletableFuture<SendResult<String, Object>> future = kafkaTemplate.send(record);

        future.whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("[FAIL] orderId={} could not be published: {}",
                        order.getOrderId(), ex.getMessage(), ex);
            } else {
                var meta = result.getRecordMetadata();
                log.info("[SENT] orderId={} topic={} partition={} offset={}",
                        order.getOrderId(), meta.topic(), meta.partition(), meta.offset());
            }
        });

        return future;
    }
}
