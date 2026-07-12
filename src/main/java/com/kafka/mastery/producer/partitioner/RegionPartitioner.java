package com.kafka.mastery.producer.partitioner;

import org.apache.kafka.clients.producer.Partitioner;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.PartitionInfo;

import java.util.List;
import java.util.Map;

/**
 * Region-aware partitioner (demo).
 *
 * <p>Routes records whose KEY starts with the region prefix ({@code US-}, {@code EU-},
 * {@code APAC-}) to a fixed partition band, guaranteeing per-region locality and
 * simplifying downstream analytics.
 *
 * <p>To use, set on a producer:
 * <pre>{@code
 *   props.put(ProducerConfig.PARTITIONER_CLASS_CONFIG, RegionPartitioner.class.getName());
 * }</pre>
 *
 * <p>NOTE: In the default {@code KafkaTemplate} we let Kafka's built-in
 * <b>sticky partitioner</b> do batching, which is usually the right call.
 * Use a custom partitioner only when data locality is required.
 */
public class RegionPartitioner implements Partitioner {

    @Override
    public int partition(String topic, Object key, byte[] keyBytes,
                         Object value, byte[] valueBytes, Cluster cluster) {

        List<PartitionInfo> partitions = cluster.availablePartitionsForTopic(topic);
        int numPartitions = partitions.size();
        if (numPartitions == 0) return 0;

        String k = key == null ? "" : key.toString();
        if (k.startsWith("US-"))   return 0 % numPartitions;
        if (k.startsWith("EU-"))   return 1 % numPartitions;
        if (k.startsWith("APAC-")) return 2 % numPartitions;

        // fallback — hash across remaining partitions
        return (Math.abs(k.hashCode()) % Math.max(numPartitions - 3, 1)) + 3 % numPartitions;
    }

    @Override public void close() { }
    @Override public void configure(Map<String, ?> configs) { }
}
