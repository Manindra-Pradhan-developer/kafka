package com.kafka.mastery.consumer;

import com.kafka.mastery.model.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Consumer bound to the Dead Letter Topic.
 *
 * <p>Purpose:
 * <ul>
 *   <li>Alerting / metrics (page on-call when messages hit the DLT)</li>
 *   <li>Diagnostic archival to a durable store</li>
 *   <li>Manual replay tooling</li>
 * </ul>
 */
@Slf4j
@Component
public class DltConsumer {

    @KafkaListener(
            topics  = "#{@appKafkaProperties.topics.ordersDlt}",
            groupId = "orders-dlt-observer-group"
    )
    public void observeDlt(ConsumerRecord<String, OrderEvent> record, Acknowledgment ack) {
        log.error("[DLT-OBSERVER] partition={} offset={} key={} value={} headers={}",
                record.partition(), record.offset(), record.key(), record.value(),
                record.headers());
        ack.acknowledge();
    }
}
