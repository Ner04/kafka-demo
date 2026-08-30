package com.learning.kafkademo.config;

/**
 * Every topic this project uses, in one place.
 *
 * <p>They are {@code static final String} constants rather than properties because Java
 * annotations — {@code @KafkaListener(topics = ...)} — can only take compile-time constants.
 *
 * <p>A <b>topic</b> is a name. That is genuinely all it is at the API level. Physically it is a
 * set of numbered <b>partitions</b>, and each partition is an append-only log file on disk on
 * some broker. "Publishing to a topic" always means "appending to exactly one partition of it".
 */
public final class Topics {

    private Topics() {
    }

    /** 3 partitions, RF 3 — the main workhorse topic for producer/consumer labs. */
    public static final String ORDERS = "orders";

    /** Where {@code @RetryableTopic} parks records that failed every retry. */
    public static final String ORDERS_DLT = "unreliable-orders-dlt";

    /** 2 partitions, RF 3 — a second topic so you can see per-topic leadership differ. */
    public static final String PAYMENTS = "payments";

    /** 1 partition, RF 3 — total ordering, but throughput capped at one consumer. */
    public static final String SINGLE_PARTITION = "single-partition-demo";

    /** cleanup.policy=compact — Kafka keeps only the LATEST value per key, forever. */
    public static final String COMPACTED_PROFILES = "user-profiles-compacted";

    /** retention.ms=60s — records vanish after a minute. Proves retention is time-based. */
    public static final String SHORT_RETENTION = "short-retention-demo";

    /** Consumed by a listener that deliberately fails, to demo retries + DLT. */
    public static final String UNRELIABLE = "unreliable-orders";

    /** Kafka Streams input (plain text lines). */
    public static final String STREAMS_INPUT = "streams-input";

    /** Kafka Streams output (word -> count). */
    public static final String STREAMS_OUTPUT = "streams-word-counts";
}
