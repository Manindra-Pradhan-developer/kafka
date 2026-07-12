package com.kafka.mastery.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

import java.util.Map;

/**
 * Programmatic topic creation.
 *
 * <p>Spring's {@code KafkaAdmin} will pick up any {@link NewTopic} bean at
 * startup and create it if missing (idempotent — safe to re-run).
 *
 * <p>Design choices per topic:
 * <ul>
 *   <li><b>orders / payments</b> — partition-count = concurrency ceiling.</li>
 *   <li><b>enriched-orders</b> — downstream fan-out; same partition count for co-partitioning.</li>
 *   <li><b>DLT</b> — smaller (2 partitions) since traffic should be tiny; long retention.</li>
 *   <li><b>revenue-by-region</b> — compacted (latest snapshot per region matters).</li>
 * </ul>
 */
@Configuration
public class KafkaTopicConfig {

    private final AppKafkaProperties props;

    public KafkaTopicConfig(AppKafkaProperties props) {
        this.props = props;
    }

    @Bean
    public NewTopic ordersTopic() {
        return TopicBuilder.name(props.getTopics().getOrders())
                .partitions(props.getPartitions())
                .replicas(props.getReplication())
                .configs(Map.of(
                        TopicConfig.RETENTION_MS_CONFIG,   "604800000",   // 7 days
                        "min.insync.replicas",             "1"
                ))
                .build();
    }

    @Bean
    public NewTopic paymentsTopic() {
        return TopicBuilder.name(props.getTopics().getPayments())
                .partitions(props.getPartitions())
                .replicas(props.getReplication())
                .build();
    }

    @Bean
    public NewTopic enrichedOrdersTopic() {
        return TopicBuilder.name(props.getTopics().getEnrichedOrders())
                .partitions(props.getPartitions())
                .replicas(props.getReplication())
                .build();
    }

    /** Dead Letter Topic — long retention so ops can inspect failures. */
    @Bean
    public NewTopic ordersDltTopic() {
        return TopicBuilder.name(props.getTopics().getOrdersDlt())
                .partitions(2)
                .replicas(props.getReplication())
                .configs(Map.of(
                        TopicConfig.RETENTION_MS_CONFIG, "2592000000"  // 30 days
                ))
                .build();
    }

    /** COMPACTED — keeps latest snapshot per key (region). */
    @Bean
    public NewTopic revenueByRegionTopic() {
        return TopicBuilder.name(props.getTopics().getRevenueByRegion())
                .partitions(props.getPartitions())
                .replicas(props.getReplication())
                .configs(Map.of(
                        TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_COMPACT,
                        TopicConfig.MIN_CLEANABLE_DIRTY_RATIO_CONFIG, "0.1"
                ))
                .build();
    }

    @Bean
    public NewTopic fraudAlertsTopic() {
        return TopicBuilder.name(props.getTopics().getFraudAlerts())
                .partitions(3)
                .replicas(props.getReplication())
                .build();
    }
}
