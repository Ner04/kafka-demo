package com.learning.kafkademo.streams;

import com.learning.kafkademo.config.Topics;
import com.learning.kafkademo.util.DemoEvent;
import com.learning.kafkademo.util.DemoEventBus;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.state.KeyValueStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;

import java.util.Arrays;
import java.util.Locale;

/**
 * Kafka Streams: the same topics, processed as a continuous, stateful computation.
 *
 * <p>Disabled by default. Enable with {@code --demo.streams.enabled=true} (Lab 09), because it
 * starts its own consumer group and creates several internal topics.
 *
 * <h2>What Streams actually is</h2>
 * Not a cluster, not a server — a <b>library</b>. This JVM is the whole runtime. Under the hood
 * it is a consumer, a producer, and a local RocksDB store, wired together by a topology. Scaling
 * means starting more copies of your app; they form one consumer group and split the partitions,
 * exactly like any other consumer group.
 *
 * <h2>The two abstractions</h2>
 * <ul>
 *   <li>{@link KStream} — a <b>record stream</b>. Every record is an independent fact:
 *       "this happened". Appending is the only operation.</li>
 *   <li>{@link KTable} — a <b>changelog stream</b>. Every record is an update to a key:
 *       "the current value for K is now V". A KTable is exactly what you get if you replay a
 *       compacted topic — which is not a coincidence, it is the implementation.</li>
 * </ul>
 *
 * <h2>Where the state lives, and why it survives a crash</h2>
 * {@code count()} keeps its running totals in a local RocksDB store on disk. That alone would
 * be lost if the pod died. So every write to the store is also written to a <b>changelog
 * topic</b> in Kafka ({@code kafka-demo-streams-word-counts-store-changelog}), which is
 * compacted. On restart — or when another instance takes over the partition after a rebalance —
 * the store is rebuilt by replaying that changelog. Kafka is the durability layer; RocksDB is
 * just a fast local cache of it.
 *
 * <h2>Repartitioning</h2>
 * {@code groupBy} changes the key from "line" to "word". Records with the same word must end up
 * on the same partition for the count to be correct, so Streams silently writes them to an
 * internal <b>repartition topic</b> keyed by word and reads them back. That extra round trip
 * through Kafka is invisible in the code and very visible in your topic list — worth knowing
 * before you wonder where all those topics came from.
 */
@Configuration
@EnableKafkaStreams
@ConditionalOnProperty(name = "demo.streams.enabled", havingValue = "true")
public class WordCountTopology {

    private static final Logger log = LoggerFactory.getLogger(WordCountTopology.class);

    public static final String STORE_NAME = "word-counts-store";

    private final DemoEventBus bus;

    public WordCountTopology(DemoEventBus bus) {
        this.bus = bus;
    }

    /**
     * Spring injects the {@link StreamsBuilder} managed by {@code StreamsBuilderFactoryBean};
     * returning a bean from this method is enough to register the topology. The stream is
     * started for you after the context refreshes.
     */
    @Bean
    public KStream<String, String> wordCountStream(StreamsBuilder builder) {

        KStream<String, String> lines = builder.stream(
                Topics.STREAMS_INPUT,
                Consumed.with(Serdes.String(), Serdes.String()));

        KTable<String, Long> counts = lines
                .peek((key, value) -> {
                    log.info("[streams] in: key={} value={}", key, value);
                    bus.publish(DemoEvent.info("streams", "input line: \"" + value + "\""));
                })
                // one record in -> many records out
                .flatMapValues(line -> Arrays.asList(line.toLowerCase(Locale.ROOT).split("\\W+")))
                .filter((key, word) -> word != null && !word.isBlank())
                // re-key by word. THIS is what forces a repartition topic.
                .map((key, word) -> new KeyValue<>(word, word))
                .groupByKey(Grouped.with(Serdes.String(), Serdes.String()))
                // the stateful bit: a local store, backed by a compacted changelog topic.
                // The verbose generics name the physical store type (bytes in, bytes out) —
                // the serdes above it are what make it a Map<String, Long> to your code.
                .count(Materialized.<String, Long, KeyValueStore<Bytes, byte[]>>as(STORE_NAME)
                        .withKeySerde(Serdes.String())
                        .withValueSerde(Serdes.Long()));

        counts.toStream()
                .peek((word, count) -> log.info("[streams] out: {} -> {}", word, count))
                .to(Topics.STREAMS_OUTPUT, Produced.with(Serdes.String(), Serdes.Long()));

        return lines;
    }
}
