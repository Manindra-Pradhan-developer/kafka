package com.kafka.mastery.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;

/**
 * Output of the Order ⨝ Payment stream-stream join.
 * Published to {@code orders.enriched.v1}.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class EnrichedOrder {
    private String orderId;
    private String customerId;
    private String region;
    private BigDecimal orderAmount;
    private BigDecimal paidAmount;
    private String paymentMethod;
    private String paymentStatus;
    private boolean amountMatches;    // fraud signal: order.amount != payment.amount
}
