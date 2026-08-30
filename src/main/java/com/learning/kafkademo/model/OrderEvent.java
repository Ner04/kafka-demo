package com.learning.kafkademo.model;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * The payload we push through Kafka.
 *
 * <p>Kafka itself does not care: to a broker a record is just {@code byte[] key} and
 * {@code byte[] value}. Serialization is entirely a client-side concern. Here we use
 * Spring's {@code JsonSerializer} / {@code JsonDeserializer} (Jackson under the hood).
 *
 * <p>In production people usually reach for Avro or Protobuf plus a Schema Registry, because
 * JSON has no schema evolution story — rename a field and every consumer breaks silently.
 *
 * <p>Note {@code region}: we use it as the message KEY in several demos, because the key is
 * what determines the partition, and therefore what determines ordering.
 */
public record OrderEvent(
        String orderId,
        String customerId,
        String region,
        String item,
        int quantity,
        BigDecimal amount,
        Instant createdAt) {

    public static OrderEvent of(String orderId, String customerId, String region,
                                String item, int quantity, BigDecimal amount) {
        return new OrderEvent(orderId, customerId, region, item, quantity, amount, Instant.now());
    }
}
