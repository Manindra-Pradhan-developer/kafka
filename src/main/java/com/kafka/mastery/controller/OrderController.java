package com.kafka.mastery.controller;

import com.kafka.mastery.consumer.OrderConsumer;
import com.kafka.mastery.model.OrderEvent;
import com.kafka.mastery.model.PaymentEvent;
import com.kafka.mastery.model.RevenueSnapshot;
import com.kafka.mastery.producer.OrderProducer;
import com.kafka.mastery.producer.TransactionalOrderPublisher;
import com.kafka.mastery.streams.RevenueQueryService;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * REST facade to trigger every scenario in the project.
 *
 * <pre>
 *   POST /orders                     — produce a single order
 *   POST /orders/tx                  — produce order + payment atomically (Kafka transaction)
 *   POST /orders/bulk?count=10000    — throughput test (async fire-and-forget)
 *   GET  /revenue/{region}           — interactive query against Streams state store
 *   GET  /revenue/{region}/host      — which instance owns this key
 *   GET  /stats                      — processed count
 * </pre>
 */
@RestController
@RequiredArgsConstructor
public class OrderController {

    private static final String[] REGIONS = { "US", "EU", "APAC" };
    private static final String[] SKUS    = { "SKU-A", "SKU-B", "SKU-C", "SKU-D" };

    private final OrderProducer               producer;
    private final TransactionalOrderPublisher txPublisher;
    private final RevenueQueryService         queryService;
    private final OrderConsumer               orderConsumer;

    // ---------- 1. Single order ----------
    @PostMapping("/orders")
    public Map<String, Object> single() {
        OrderEvent o = randomOrder();
        producer.publish(o);
        return Map.of("published", o);
    }

    // ---------- 2. Transactional (order + payment together) ----------
    @PostMapping("/orders/tx")
    public Map<String, Object> transactional() {
        OrderEvent o   = randomOrder();
        PaymentEvent p = PaymentEvent.builder()
                .paymentId(UUID.randomUUID().toString())
                .orderId(o.getOrderId())
                .amount(o.getAmount())
                .method(PaymentEvent.PaymentMethod.CARD)
                .status(PaymentEvent.PaymentStatus.SUCCESS)
                .paidAt(Instant.now())
                .build();
        txPublisher.publishOrderWithPayment(o, p);
        return Map.of("order", o, "payment", p);
    }

    // ---------- 3. Bulk load (throughput demo) ----------
    @PostMapping("/orders/bulk")
    public Map<String, Object> bulk(@RequestParam(defaultValue = "10000") int count,
                                    @RequestParam(defaultValue = "8") int threads) throws InterruptedException {
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        AtomicInteger sent = new AtomicInteger();

        long t0 = System.currentTimeMillis();
        for (int i = 0; i < count; i++) {
            pool.submit(() -> {
                producer.publish(randomOrder());
                sent.incrementAndGet();
            });
        }
        pool.shutdown();
        pool.awaitTermination(2, TimeUnit.MINUTES);
        long ms = System.currentTimeMillis() - t0;

        return Map.of(
                "sent", sent.get(),
                "elapsedMs", ms,
                "throughputMsgsPerSec", ms == 0 ? -1 : (sent.get() * 1000L / ms)
        );
    }

    // ---------- 4. Interactive Query ----------
    @GetMapping("/revenue/{region}")
    public List<RevenueSnapshot> revenue(@PathVariable String region,
                                         @RequestParam(defaultValue = "60") int lastMinutes) {
        Instant now  = Instant.now();
        Instant from = now.minusSeconds(lastMinutes * 60L);
        return queryService.revenueForRegion(region.toUpperCase(), from, now);
    }

    @GetMapping("/revenue/{region}/host")
    public Map<String, Object> host(@PathVariable String region) {
        return Map.of("region", region.toUpperCase(),
                      "activeHost", queryService.owningHostForKey(region.toUpperCase()));
    }

    // ---------- 5. Stats ----------
    @GetMapping("/stats")
    public Map<String, Object> stats() {
        return Map.of("processedByOrderConsumer", orderConsumer.processedCount());
    }

    // ---------- helpers ----------
    private OrderEvent randomOrder() {
        Random rnd = new Random();
        String region = REGIONS[rnd.nextInt(REGIONS.length)];
        return OrderEvent.builder()
                .orderId(region + "-" + UUID.randomUUID())
                .customerId("C-" + rnd.nextInt(1_000_000))
                .region(region)
                .productSku(SKUS[rnd.nextInt(SKUS.length)])
                .quantity(1 + rnd.nextInt(5))
                .amount(BigDecimal.valueOf(10 + rnd.nextInt(990)))
                .status(OrderEvent.OrderStatus.CREATED)
                .createdAt(Instant.now())
                .build();
    }
}
