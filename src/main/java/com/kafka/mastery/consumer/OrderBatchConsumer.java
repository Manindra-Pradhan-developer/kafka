package com.kafka.mastery.consumer;

import com.kafka.mastery.model.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * BATCH consumer — polls a chunk of records and processes them together.
 *
 * <p>Massive win for throughput-heavy pipelines:
 * <ul>
 *   <li>One JDBC batch insert instead of N inserts</li>
 *   <li>One S3 multipart upload instead of N puts</li>
 *   <li>One vector-DB embedding call for N docs</li>
 * </ul>
 *
 * <p>Tune with {@code max-poll-records} + {@code fetch.min.bytes} +
 * {@code fetch.max.wait.ms} to shape the batch size / latency trade-off.
 */
@Slf4j
@Component
public class OrderBatchConsumer {

    // Bind to a DIFFERENT group so it runs in parallel with OrderConsumer.
    @KafkaListener(
            topics           = "#{@appKafkaProperties.topics.orders}",
            groupId          = "order-batch-analytics-group",
            containerFactory = "batchListenerContainerFactory"
    )
    public void consumeBatch(List<ConsumerRecord<String, OrderEvent>> records, Acknowledgment ack) {
        if (records.isEmpty()) {
            ack.acknowledge();
            return;
        }
        log.info("[BATCH] size={} first-offset={} last-offset={} first-partition={}",
                records.size(),
                records.get(0).offset(),
                records.get(records.size() - 1).offset(),
                records.get(0).partition());

        // ---- Simulate a bulk write ----
        // dao.batchInsert( records.stream().map(ConsumerRecord::value).toList() );

        ack.acknowledge(); // commit the entire batch atomically
    }
}
