package com.learning.kafkademo.model;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * A second event type, on a second topic, so the labs can show:
 * <ul>
 *   <li>a producer writing to two topics inside ONE transaction (all-or-nothing), and</li>
 *   <li>partition leadership being distributed differently per topic.</li>
 * </ul>
 */
public record PaymentEvent(
        String paymentId,
        String orderId,
        BigDecimal amount,
        String status,
        Instant createdAt) {

    public static PaymentEvent of(String paymentId, String orderId, BigDecimal amount, String status) {
        return new PaymentEvent(paymentId, orderId, amount, status, Instant.now());
    }
}
