package com.kafka.mastery.consumer;

import com.kafka.mastery.model.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Single-record consumer with <b>manual acknowledgment</b>.
 *
 * <p>Manual ack is the default choice for reliable pipelines:
 * we only commit the offset AFTER the business logic succeeds, so a
 * crash mid-processing means the message is redelivered — never lost.
 *
 * <p>Combined with idempotent handlers, this gives effective exactly-once processing.
 *
 * <p>{@code concurrency=3} => three consumer threads, each owning a subset of
 * partitions. Total in-flight parallelism scales linearly with partitions.
 */
@Slf4j
@Component
public class OrderConsumer {

    private final AtomicLong processed = new AtomicLong();

    @KafkaListener(
            topics            = "#{@appKafkaProperties.topics.orders}",
            groupId           = "order-processing-group",
            containerFactory  = "orderListenerContainerFactory",
            concurrency       = "3"
    )
    public void consume(ConsumerRecord<String, OrderEvent> record,
                        Acknowledgment ack,
                        @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                        @Header(KafkaHeaders.OFFSET) long offset,
                        @Header(name = "x-correlation-id", required = false) byte[] corrId) {

        OrderEvent order = record.value();
        log.info("[CONSUME] partition={} offset={} orderId={} corr={} qty={} amount={}",
                partition, offset, order.getOrderId(),
                corrId == null ? "-" : new String(corrId),
                order.getQuantity(), order.getAmount());

        try {
            businessLogic(order);
            ack.acknowledge();  // commit offset ONLY after success
            processed.incrementAndGet();
        } catch (Exception ex) {
            // Do NOT acknowledge — DefaultErrorHandler (from KafkaConsumerConfig)
            // will retry with backoff, then publish to the DLT.
            throw ex;
        }
    }

    private void businessLogic(OrderEvent order) {
        // Simulate: validation, DB write, external call, etc.
        if (order.getAmount() == null || order.getAmount().signum() < 0) {
            // Non-retryable — will skip retries and go straight to DLT
            throw new IllegalArgumentException("Negative amount for order " + order.getOrderId());
        }
        // simulate downstream call latency
        try { Thread.sleep(5); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }

    public long processedCount() { return processed.get(); }
}
