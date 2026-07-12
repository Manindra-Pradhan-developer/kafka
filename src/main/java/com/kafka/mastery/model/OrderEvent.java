package com.kafka.mastery.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Order event — flows through {@code orders.v1}.
 *
 * <p>Design notes:
 * <ul>
 *   <li>{@code orderId} is the message KEY → guarantees ordering per order.</li>
 *   <li>{@code region} used by custom partitioner for locality routing (demo).</li>
 *   <li>{@code amount} feeds windowed revenue aggregation.</li>
 * </ul>
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class OrderEvent {

    private String orderId;
    private String customerId;
    private String region;          // US, EU, APAC ...
    private String productSku;
    private int quantity;
    private BigDecimal amount;
    private OrderStatus status;

    @JsonFormat(shape = JsonFormat.Shape.STRING)
    private Instant createdAt;

    public enum OrderStatus { CREATED, PAID, SHIPPED, CANCELLED }
}
