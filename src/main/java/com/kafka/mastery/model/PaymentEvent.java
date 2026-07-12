package com.kafka.mastery.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Payment event — flows through {@code payments.v1}.
 * Joined with OrderEvent in Streams to produce an enriched view.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class PaymentEvent {

    private String paymentId;
    private String orderId;        // same key as OrderEvent for co-partitioning
    private BigDecimal amount;
    private PaymentMethod method;
    private PaymentStatus status;

    @JsonFormat(shape = JsonFormat.Shape.STRING)
    private Instant paidAt;

    public enum PaymentMethod  { CARD, UPI, WALLET, BANK_TRANSFER }
    public enum PaymentStatus  { SUCCESS, FAILED, PENDING }
}
