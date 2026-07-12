package com.kafka.mastery.streams;

import com.kafka.mastery.config.AppKafkaProperties;
import com.kafka.mastery.model.EnrichedOrder;
import com.kafka.mastery.model.OrderEvent;
import com.kafka.mastery.model.PaymentEvent;
import com.kafka.mastery.model.RevenueSnapshot;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.state.WindowStore;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.support.serializer.JsonSerde;

import java.math.BigDecimal;
import java.time.Duration;

/**
 * <h2>Kafka Streams Topology</h2>
 *
 * <p>Real-time pipeline built with the DSL:
 * <pre>
 *  orders ──┐
 *           ├─► [stream-stream join, 30s window]  ──►  enriched-orders  ──►  fraud-alerts (filter)
 *  payments ┘
 *
 *  orders ──► [tumbling 1-min window per region] ──►  revenue-by-region (compacted, queryable)
 * </pre>
 *
 * <p>Covered concepts:
 * <ul>
 *   <li>KStream vs KTable (event stream vs changelog table)</li>
 *   <li>Stateless ops: filter, map, mapValues, branch/split</li>
 *   <li>Stateful ops: groupByKey → aggregate / count</li>
 *   <li>Windowing: tumbling, hopping, session</li>
 *   <li>Joins: stream-stream (windowed), stream-table, table-table</li>
 *   <li>Materialized state stores + interactive queries</li>
 *   <li>{@code exactly_once_v2} processing guarantee</li>
 * </ul>
 */
@Slf4j
@Configuration
@RequiredArgsConstructor
public class OrderStreamsTopology {

    public static final String REVENUE_STORE = "revenue-by-region-store";

    private final AppKafkaProperties props;

    // -----------------------------------------------------------------
    //  Serdes
    // -----------------------------------------------------------------
    private JsonSerde<OrderEvent>       orderSerde()    { return new JsonSerde<>(OrderEvent.class).noTypeInfo(); }
    private JsonSerde<PaymentEvent>     paymentSerde()  { return new JsonSerde<>(PaymentEvent.class).noTypeInfo(); }
    private JsonSerde<EnrichedOrder>    enrichedSerde() { return new JsonSerde<>(EnrichedOrder.class).noTypeInfo(); }
    private JsonSerde<RevenueSnapshot>  revenueSerde()  { return new JsonSerde<>(RevenueSnapshot.class).noTypeInfo(); }

    // -----------------------------------------------------------------
    //  Topology
    // -----------------------------------------------------------------
    @Bean
    public KStream<String, OrderEvent> pipeline(StreamsBuilder builder) {

        // ---------- 1. Source streams ----------
        KStream<String, OrderEvent> orders =
                builder.stream(props.getTopics().getOrders(),
                        Consumed.with(Serdes.String(), orderSerde()))
                       .peek((k, v) -> log.debug("[stream] order in: {}", k));

        KStream<String, PaymentEvent> payments =
                builder.stream(props.getTopics().getPayments(),
                        Consumed.with(Serdes.String(), paymentSerde()));

        // ---------- 2. Stateless transformation — normalise + filter ----------
        KStream<String, OrderEvent> valid = orders
                .filter((k, v) -> v != null && v.getAmount() != null && v.getAmount().signum() > 0)
                .mapValues(o -> {
                    o.setRegion(o.getRegion() == null ? "UNKNOWN" : o.getRegion().toUpperCase());
                    return o;
                });

        // ---------- 3. Stream-stream join within a 30-second window ----------
        KStream<String, EnrichedOrder> enriched = valid.join(
                payments,
                this::merge,                                    // ValueJoiner
                JoinWindows.ofTimeDifferenceAndGrace(
                        Duration.ofSeconds(30), Duration.ofSeconds(10)),
                StreamJoined.with(Serdes.String(), orderSerde(), paymentSerde())
        );

        enriched.to(props.getTopics().getEnrichedOrders(),
                Produced.with(Serdes.String(), enrichedSerde()));

        // ---------- 4. Branching — fraud vs happy path ----------
        java.util.Map<String, KStream<String, EnrichedOrder>> branches = enriched.split(Named.as("out-"))
                .branch((k, v) -> !v.isAmountMatches(),
                        Branched.as("fraud"))
                .defaultBranch(Branched.as("clean"));

        branches.get("out-fraud")
                .peek((k, v) -> log.warn("[FRAUD] key={} order={} paid={}",
                        k, v.getOrderAmount(), v.getPaidAmount()))
                .to(props.getTopics().getFraudAlerts(),
                        Produced.with(Serdes.String(), enrichedSerde()));

        // ---------- 5. Windowed aggregation — revenue per region per minute ----------
        KTable<Windowed<String>, RevenueSnapshot> revenue = valid
                .selectKey((k, v) -> v.getRegion())             // re-key by region
                .groupByKey(Grouped.with(Serdes.String(), orderSerde()))
                .windowedBy(TimeWindows.ofSizeAndGrace(
                        Duration.ofMinutes(1), Duration.ofSeconds(15)))
                .aggregate(
                        () -> RevenueSnapshot.builder()
                                .orderCount(0).totalRevenue(BigDecimal.ZERO).build(),
                        (region, order, agg) -> RevenueSnapshot.builder()
                                .region(region)
                                .orderCount(agg.getOrderCount() + 1)
                                .totalRevenue(agg.getTotalRevenue().add(order.getAmount()))
                                .build(),
                        Materialized.<String, RevenueSnapshot, WindowStore<org.apache.kafka.common.utils.Bytes, byte[]>>
                                as(REVENUE_STORE)
                                .withKeySerde(Serdes.String())
                                .withValueSerde(revenueSerde())
                );

        // Emit final windows to a compacted output topic (great for dashboards).
        revenue.toStream()
               .map((winKey, agg) -> {
                   if (agg == null) return KeyValue.pair(winKey.key(), null);
                   agg.setRegion(winKey.key());
                   agg.setWindowStartEpochMs(winKey.window().start());
                   agg.setWindowEndEpochMs(winKey.window().end());
                   return KeyValue.pair(winKey.key(), agg);
               })
               .to(props.getTopics().getRevenueByRegion(),
                       Produced.with(Serdes.String(), revenueSerde()));

        return orders;
    }

    /* ----------------------------------------------------------------- */

    private EnrichedOrder merge(OrderEvent o, PaymentEvent p) {
        boolean matches = o.getAmount() != null
                       && p.getAmount() != null
                       && o.getAmount().compareTo(p.getAmount()) == 0;
        return EnrichedOrder.builder()
                .orderId(o.getOrderId())
                .customerId(o.getCustomerId())
                .region(o.getRegion())
                .orderAmount(o.getAmount())
                .paidAmount(p.getAmount())
                .paymentMethod(p.getMethod() == null ? null : p.getMethod().name())
                .paymentStatus(p.getStatus() == null ? null : p.getStatus().name())
                .amountMatches(matches)
                .build();
    }
}
