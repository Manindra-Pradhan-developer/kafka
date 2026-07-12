package com.kafka.mastery.consumer;

import com.kafka.mastery.model.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.DltStrategy;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;

/**
 * NON-BLOCKING retries using {@link RetryableTopic}.
 *
 * <p>Traditional {@code DefaultErrorHandler} pauses the partition during
 * retry back-off — that's <b>blocking</b>. For high-throughput topics you
 * usually don't want to stall the partition just because one record is slow.
 *
 * <p>{@code @RetryableTopic} auto-creates {@code <topic>-retry-0},
 * {@code -retry-1}, ..., and the DLT. On failure the record is <b>forwarded</b>
 * to the next retry topic (with a delay) and the original partition can keep
 * flowing — a huge win for throughput and lag.
 *
 * <p>NOTE: this listener is bound to the <b>enriched-orders</b> topic to avoid
 * competing with the OrderConsumer's group on the same topic.
 */
@Slf4j
@Component
public class NonBlockingRetryConsumer {

    @RetryableTopic(
            attempts             = "4",
            backoff              = @Backoff(delay = 1000, multiplier = 2.0, maxDelay = 8000),
            autoCreateTopics     = "true",
            dltStrategy          = DltStrategy.FAIL_ON_ERROR,
            exclude              = { IllegalArgumentException.class }   // bad data -> DLT immediately
    )
    @KafkaListener(
            topics  = "#{@appKafkaProperties.topics.enrichedOrders}",
            groupId = "enriched-order-analytics-group"
    )
    public void handle(ConsumerRecord<String, OrderEvent> record) {
        log.info("[ENRICHED-CONSUME] key={} partition={} offset={}",
                record.key(), record.partition(), record.offset());

        // Simulate a transient failure for demo
        if (Math.random() < 0.05) {
            throw new RuntimeException("Transient downstream error");
        }
    }

    @DltHandler
    public void dlt(ConsumerRecord<String, OrderEvent> record) {
        log.error("[DLT] Giving up on key={} value={} partition={} offset={}",
                record.key(), record.value(), record.partition(), record.offset());
        // In production: persist to DB / alert on-call / emit metric
    }
}
