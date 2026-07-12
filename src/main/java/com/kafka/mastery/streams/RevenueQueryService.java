package com.kafka.mastery.streams;

import com.kafka.mastery.model.RevenueSnapshot;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyQueryMetadata;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.errors.InvalidStateStoreException;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyWindowStore;
import org.apache.kafka.streams.state.WindowStoreIterator;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * INTERACTIVE QUERIES — read the Kafka Streams state store directly, without
 * a separate database. Delivers sub-millisecond lookups on already-computed
 * aggregates. Perfect for real-time dashboards.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class RevenueQueryService {

    private final StreamsBuilderFactoryBean streamsFactory;

    public List<RevenueSnapshot> revenueForRegion(String region, Instant from, Instant to) {
        KafkaStreams streams = streamsFactory.getKafkaStreams();
        if (streams == null || !streams.state().isRunningOrRebalancing()) {
            log.warn("Streams not running; state = {}", streams == null ? "null" : streams.state());
            return List.of();
        }
        try {
            ReadOnlyWindowStore<String, RevenueSnapshot> store = streams.store(
                    StoreQueryParameters.fromNameAndType(
                            OrderStreamsTopology.REVENUE_STORE,
                            QueryableStoreTypes.windowStore()));

            List<RevenueSnapshot> out = new ArrayList<>();
            try (WindowStoreIterator<RevenueSnapshot> it = store.fetch(region, from, to)) {
                while (it.hasNext()) {
                    var entry = it.next();
                    out.add(entry.value);
                }
            }
            return out;
        } catch (InvalidStateStoreException ex) {
            log.warn("State store not ready yet: {}", ex.getMessage());
            return List.of();
        }
    }

    /**
     * Discovers WHICH instance owns the key — the basis of a multi-instance
     * Streams cluster where each instance forwards queries to the right node.
     */
    public String owningHostForKey(String region) {
        KafkaStreams streams = streamsFactory.getKafkaStreams();
        if (streams == null) return null;
        KeyQueryMetadata md = streams.queryMetadataForKey(
                OrderStreamsTopology.REVENUE_STORE,
                region,
                new org.apache.kafka.common.serialization.StringSerializer());
        return md == null ? null : md.activeHost().toString();
    }
}
