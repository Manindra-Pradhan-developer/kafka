package com.kafka.mastery.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;

/**
 * Windowed aggregation output — total revenue per region per time window.
 * Published to {@code analytics.revenue-by-region.v1}.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class RevenueSnapshot {
    private String region;
    private long   windowStartEpochMs;
    private long   windowEndEpochMs;
    private long   orderCount;
    private BigDecimal totalRevenue;
}
