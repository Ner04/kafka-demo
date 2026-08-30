package com.learning.kafkademo.util;

import java.time.Instant;

/**
 * One line in the live dashboard feed.
 *
 * <p>Deliberately carries the four coordinates that identify a record in Kafka:
 * <b>topic</b>, <b>partition</b>, <b>offset</b> and <b>key</b>. Together
 * (topic, partition, offset) is the address of a record — it is unique and immutable, and it is
 * the only thing a consumer group actually remembers.
 */
public record DemoEvent(
        Instant at,
        String kind,        // PRODUCED | CONSUMED | ERROR | INFO | REBALANCE
        String source,      // the class or listener that emitted it
        String topic,
        Integer partition,
        Long offset,
        String key,
        String group,       // consumer group id, when relevant
        String thread,
        String message) {

    public static DemoEvent produced(String source, String topic, Integer partition, Long offset,
                                     String key, String message) {
        return new DemoEvent(Instant.now(), "PRODUCED", source, topic, partition, offset, key,
                null, Thread.currentThread().getName(), message);
    }

    /** {@code partition} and {@code offset} are boxed because a batch spans several of both. */
    public static DemoEvent consumed(String source, String topic, Integer partition, Long offset,
                                     String key, String group, String message) {
        return new DemoEvent(Instant.now(), "CONSUMED", source, topic, partition, offset, key,
                group, Thread.currentThread().getName(), message);
    }

    public static DemoEvent rebalance(String source, String group, String message) {
        return new DemoEvent(Instant.now(), "REBALANCE", source, null, null, null, null,
                group, Thread.currentThread().getName(), message);
    }

    public static DemoEvent error(String source, String topic, Integer partition, Long offset,
                                  String key, String message) {
        return new DemoEvent(Instant.now(), "ERROR", source, topic, partition, offset, key,
                null, Thread.currentThread().getName(), message);
    }

    public static DemoEvent info(String source, String message) {
        return new DemoEvent(Instant.now(), "INFO", source, null, null, null, null,
                null, Thread.currentThread().getName(), message);
    }
}
