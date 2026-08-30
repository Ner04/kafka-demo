package com.learning.kafkademo.config;

import org.apache.kafka.common.config.TopicConfig;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.apache.kafka.clients.admin.NewTopic;

/**
 * Topic creation, done declaratively.
 *
 * <p>Any {@link NewTopic} bean in the context is picked up by Spring's {@code KafkaAdmin}, which
 * uses an {@code AdminClient} to create it at startup if it does not already exist. Existing
 * topics are <b>not</b> modified — if you change {@code partitions} here, you must delete the
 * topic (or use {@code kafka-topics.sh --alter}) for it to take effect.
 *
 * <h2>The three numbers that define a topic</h2>
 * <ul>
 *   <li><b>partitions</b> — the unit of parallelism AND of ordering. Ordering is guaranteed
 *       <i>within</i> a partition only. More partitions = more consumers can work in parallel,
 *       but also more open files, more leader elections, and no global order.
 *       <b>You can add partitions later, never remove them</b>, and adding them breaks
 *       key-to-partition stickiness (see docs/02-topics-partitions.md).</li>
 *   <li><b>replicas</b> (replication factor) — how many brokers hold a copy of each partition.
 *       RF=3 means one leader and two followers; you can lose 2 brokers without losing data.
 *       RF cannot exceed the number of brokers.</li>
 *   <li><b>min.insync.replicas</b> — with {@code acks=all}, how many replicas must have the
 *       record before the producer gets an ack. RF=3 + minISR=2 is the standard durable combo:
 *       it tolerates one broker failing, and <i>refuses writes</i> rather than silently
 *       accepting them when two have failed.</li>
 * </ul>
 */
@Configuration
public class KafkaTopicsConfig {

    /**
     * The main topic. 3 partitions across 3 brokers means each broker leads exactly one
     * partition — the cleanest picture for the dashboard.
     */
    @Bean
    public NewTopic ordersTopic() {
        return TopicBuilder.name(Topics.ORDERS)
                .partitions(3)
                .replicas(3)
                .config(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "2")
                // 7 days. Kafka is NOT a queue: reading does not delete. Records live here
                // until they age out or the log is compacted, no matter how many times
                // they have been consumed.
                .config(TopicConfig.RETENTION_MS_CONFIG, Long.toString(7 * 24 * 60 * 60 * 1000L))
                .build();
    }

    /** 2 partitions on a 3-broker cluster: one broker will lead 0 partitions of this topic. */
    @Bean
    public NewTopic paymentsTopic() {
        return TopicBuilder.name(Topics.PAYMENTS)
                .partitions(2)
                .replicas(3)
                .config(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "2")
                .build();
    }

    /**
     * One partition = strict total ordering of every record in the topic, at the cost of
     * exactly one useful consumer per group. This is the trade-off at the heart of Kafka.
     */
    @Bean
    public NewTopic singlePartitionTopic() {
        return TopicBuilder.name(Topics.SINGLE_PARTITION)
                .partitions(1)
                .replicas(3)
                .config(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "2")
                .build();
    }

    /**
     * A <b>compacted</b> topic. Instead of deleting old records by age, Kafka's log cleaner
     * keeps the most recent record per key forever and garbage-collects the rest. This turns
     * a topic into a durable key-value snapshot — how {@code __consumer_offsets} works, and
     * how Kafka Streams backs its state stores.
     *
     * <p>A record with a {@code null} value on a compacted topic is a <b>tombstone</b>: it
     * marks the key as deleted, and is itself removed after {@code delete.retention.ms}.
     */
    @Bean
    public NewTopic compactedProfilesTopic() {
        return TopicBuilder.name(Topics.COMPACTED_PROFILES)
                .partitions(3)
                .replicas(3)
                .config(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_COMPACT)
                // Compact aggressively so the lab shows results in ~a minute, not hours.
                .config(TopicConfig.MIN_CLEANABLE_DIRTY_RATIO_CONFIG, "0.01")
                .config(TopicConfig.SEGMENT_MS_CONFIG, "20000")
                .config(TopicConfig.DELETE_RETENTION_MS_CONFIG, "100")
                .config(TopicConfig.MAX_COMPACTION_LAG_MS_CONFIG, "30000")
                .build();
    }

    /** retention.ms = 60s. Produce, wait a minute, re-read from the beginning: gone. */
    @Bean
    public NewTopic shortRetentionTopic() {
        return TopicBuilder.name(Topics.SHORT_RETENTION)
                .partitions(1)
                .replicas(3)
                .config(TopicConfig.RETENTION_MS_CONFIG, "60000")
                .config(TopicConfig.SEGMENT_MS_CONFIG, "20000")
                .build();
    }

    /** Feeds the listener that throws on purpose, to drive the retry + DLT machinery. */
    @Bean
    public NewTopic unreliableTopic() {
        return TopicBuilder.name(Topics.UNRELIABLE)
                .partitions(3)
                .replicas(3)
                .config(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "2")
                .build();
    }

    /**
     * The dead-letter topic. {@code @RetryableTopic} would create this itself, but declaring
     * it explicitly means it exists (and is visible in the dashboard) from the first boot.
     */
    @Bean
    public NewTopic unreliableDltTopic() {
        return TopicBuilder.name(Topics.ORDERS_DLT)
                .partitions(3)
                .replicas(3)
                .build();
    }

    @Bean
    public NewTopic streamsInputTopic() {
        return TopicBuilder.name(Topics.STREAMS_INPUT).partitions(3).replicas(3).build();
    }

    @Bean
    public NewTopic streamsOutputTopic() {
        return TopicBuilder.name(Topics.STREAMS_OUTPUT)
                .partitions(3)
                .replicas(3)
                .config(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_COMPACT)
                .build();
    }
}
