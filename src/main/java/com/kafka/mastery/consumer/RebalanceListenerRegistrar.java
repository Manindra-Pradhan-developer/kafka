package com.kafka.mastery.consumer;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.ConsumerAwareRebalanceListener;
import org.springframework.stereotype.Component;

import jakarta.annotation.PostConstruct;
import java.util.Collection;

/**
 * Attaches a {@link ConsumerRebalanceListener} to every listener container.
 *
 * <p>Rebalance hooks are the last line of defence for at-least-once processing:
 * <ul>
 *   <li>{@code onPartitionsRevokedBeforeCommit} → flush in-memory state / commit offsets</li>
 *   <li>{@code onPartitionsAssigned} → warm caches, reset counters</li>
 * </ul>
 *
 * <p>Using the {@code CooperativeStickyAssignor} (set in application.yml) means
 * revoke/assign events are <b>incremental</b> — only the affected partitions
 * move; the rest keep consuming.
 */
@Slf4j
@Component
public class RebalanceListenerRegistrar {

    @Autowired
    private KafkaListenerEndpointRegistry registry;

    @Autowired
    private ConcurrentKafkaListenerContainerFactory<String, ?> orderListenerContainerFactory;

    @PostConstruct
    public void attach() {
        orderListenerContainerFactory.getContainerProperties()
                .setConsumerRebalanceListener(new ConsumerAwareRebalanceListener() {

            @Override
            public void onPartitionsRevokedBeforeCommit(
                    org.apache.kafka.clients.consumer.Consumer<?, ?> consumer,
                    Collection<TopicPartition> partitions) {
                log.warn("[REBALANCE] Revoked BEFORE commit: {}", partitions);
                // e.g. flush aggregation buffers, force commit
            }

            @Override
            public void onPartitionsRevokedAfterCommit(
                    org.apache.kafka.clients.consumer.Consumer<?, ?> consumer,
                    Collection<TopicPartition> partitions) {
                log.warn("[REBALANCE] Revoked AFTER commit: {}", partitions);
            }

            @Override
            public void onPartitionsAssigned(
                    org.apache.kafka.clients.consumer.Consumer<?, ?> consumer,
                    Collection<TopicPartition> partitions) {
                log.info("[REBALANCE] Assigned: {}", partitions);
                // e.g. warm local caches keyed by partition
            }
        });

        log.info("Attached ConsumerRebalanceListener to orderListenerContainerFactory. " +
                 "Registered listener ids: {}", registry.getListenerContainerIds());
    }
}
