package com.learning.kafkademo.config;

import com.learning.kafkademo.model.OrderEvent;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.CooperativeStickyAssignor;
import org.apache.kafka.clients.consumer.RangeAssignor;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.util.backoff.FixedBackOff;

import java.util.HashMap;
import java.util.Map;

/**
 * Consumer factories and listener containers — one per behaviour we want to demonstrate.
 *
 * <h2>The consumer, in one paragraph</h2>
 * A consumer is a single-threaded loop calling {@code poll()}. On the first poll it finds the
 * <b>group coordinator</b> (a broker chosen by hashing the group id), joins the
 * <b>consumer group</b>, and is <b>assigned</b> some partitions. From then on it fetches from
 * the leader of each assigned partition, hands records to your code, and periodically commits
 * the offset it has reached. Nothing about this is push — Kafka never sends you anything you
 * did not ask for, which is why a slow consumer can never be overwhelmed, only fall behind.
 *
 * <h2>The rule that explains most consumer questions</h2>
 * <b>Within one group, each partition is owned by exactly one consumer.</b> Therefore:
 * <ul>
 *   <li>consumers &lt; partitions -&gt; some consumers own several partitions;</li>
 *   <li>consumers = partitions -&gt; perfect 1:1, the sweet spot;</li>
 *   <li>consumers &gt; partitions -&gt; the extras sit <b>completely idle</b>. Partition count
 *       is the hard ceiling on parallelism inside a group.</li>
 * </ul>
 * Different groups are entirely independent: every group gets its own copy of every record and
 * keeps its own offsets. That is what makes Kafka a log rather than a queue.
 *
 * <h2>Two value shapes</h2>
 * Most factories here deserialize values as plain {@code String}, so the listeners can print
 * the raw JSON exactly as it sits on disk. {@link #typedOrderListenerFactory} instead uses
 * {@code JsonDeserializer} to hand you an {@link OrderEvent} directly.
 */
@Configuration
public class KafkaConsumerConfig {

    private final String bootstrapServers;

    public KafkaConsumerConfig(@Value("${spring.kafka.bootstrap-servers}") String bootstrapServers) {
        this.bootstrapServers = bootstrapServers;
    }

    private Map<String, Object> baseProps() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        // earliest: a group with NO committed offset starts at the oldest retained record.
        // latest:   it starts at the end and only sees new traffic.
        // Irrelevant once the group has committed even once — then the committed offset wins.
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        // We commit explicitly. Auto-commit ticks every 5s on a background thread and will
        // happily commit offsets for records your code has not finished processing.
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        // How many records one poll() may return. This is the real unit of work.
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 50);

        // The deadline: if you don't call poll() again within this window, the coordinator
        // assumes you are dead and rebalances your partitions away. Slow processing =>
        // raise this, or lower max.poll.records. This is THE cause of the infamous
        // "rebalance storm while processing is fine".
        props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 300_000);

        // Liveness, on a separate background thread from processing.
        props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 45_000);
        props.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 3_000);

        // Wait until at least this many bytes are available, or fetch.max.wait.ms passes.
        // Bigger = fewer, fatter fetches = more throughput, more latency.
        props.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, 1);
        props.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, 500);

        // Incremental cooperative rebalancing: consumers keep the partitions they already own
        // instead of everyone revoking everything and re-joining ("stop the world").
        props.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG,
                CooperativeStickyAssignor.class.getName());
        return props;
    }

    // ------------------------------------------------------------------ raw String values

    @Bean
    @Primary
    public ConsumerFactory<String, String> consumerFactory() {
        return new DefaultKafkaConsumerFactory<>(baseProps());
    }

    /**
     * The default container factory (this exact bean NAME is what {@code @KafkaListener} picks
     * up when you don't specify one).
     *
     * <p>{@code MANUAL_IMMEDIATE}: nothing is committed until your listener calls
     * {@code ack.acknowledge()}. Combined with committing only after the work is done, this
     * gives you <b>at-least-once</b> delivery: a crash mid-processing replays the record.
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> kafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory());
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        // Retry the record twice in-memory, 1s apart, then log and move on.
        // (Blocking retries stall the whole partition — that's why @RetryableTopic exists.)
        DefaultErrorHandler errorHandler = new DefaultErrorHandler(new FixedBackOff(1_000L, 2L));
        // Without this, a record the handler gave up on is skipped but never committed — so a
        // restart replays it and it fails again, forever. This is the poison-pill loop.
        errorHandler.setCommitRecovered(true);
        errorHandler.setAckAfterHandle(true);
        factory.setCommonErrorHandler(errorHandler);
        factory.getContainerProperties().setMicrometerEnabled(true);
        return factory;
    }

    // ------------------------------------------------------------------ typed (JSON -> record)

    /**
     * Hands your listener an {@link OrderEvent} instead of a String.
     *
     * <p>Two things matter here:
     * <ul>
     *   <li>{@code ErrorHandlingDeserializer} wraps the real deserializer. Without it, a single
     *       malformed record is a <b>poison pill</b>: deserialization fails before your listener
     *       is ever called, so the offset never advances and the consumer retries the same bad
     *       record forever. With it, the failure is turned into an exception your error handler
     *       can route to a DLT.</li>
     *   <li>{@code VALUE_DEFAULT_TYPE} tells JsonDeserializer what to build, because our producer
     *       deliberately does not write Java class names into headers.</li>
     * </ul>
     */
    @Bean
    public ConsumerFactory<String, OrderEvent> orderConsumerFactory() {
        Map<String, Object> props = baseProps();
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
        props.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, JsonDeserializer.class.getName());
        props.put(JsonDeserializer.VALUE_DEFAULT_TYPE, OrderEvent.class.getName());
        props.put(JsonDeserializer.USE_TYPE_INFO_HEADERS, false);
        props.put(JsonDeserializer.TRUSTED_PACKAGES, "com.learning.kafkademo.model");
        return new DefaultKafkaConsumerFactory<>(props);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, OrderEvent> typedOrderListenerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, OrderEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(orderConsumerFactory());
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        DefaultErrorHandler errorHandler = new DefaultErrorHandler(new FixedBackOff(1_000L, 2L));
        errorHandler.setCommitRecovered(true);
        errorHandler.setAckAfterHandle(true);
        factory.setCommonErrorHandler(errorHandler);
        return factory;
    }

    // ------------------------------------------------------------------ batch

    /**
     * Batch listeners receive {@code List<ConsumerRecord<..>>} — everything one poll returned.
     *
     * <p>This is how you get throughput when downstream work amortises: one bulk insert per
     * poll instead of 500 single-row inserts. {@code AckMode.BATCH} commits once for the whole
     * list, so a failure replays the entire batch.
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> batchListenerFactory() {
        Map<String, Object> props = baseProps();
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 500);
        props.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, 1024);
        props.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, 1000);

        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(new DefaultKafkaConsumerFactory<>(props));
        factory.setBatchListener(true);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        return factory;
    }

    // ------------------------------------------------------------------ concurrency

    /**
     * {@code concurrency = 3} means <b>three consumers in the same group inside this one JVM</b>,
     * each on its own thread with its own {@code KafkaConsumer}. The group then splits the
     * partitions between them.
     *
     * <p>Because {@code orders} has 3 partitions, you get a tidy 1:1 mapping. Set concurrency to
     * 5 and two threads will start, join, be assigned nothing, and idle forever — a perfect
     * demonstration that partitions, not threads, cap your parallelism.
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> concurrentListenerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory());
        factory.setConcurrency(3);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        return factory;
    }

    // ------------------------------------------------------------------ auto-commit

    /**
     * The dangerous-but-common default: {@code enable.auto.commit=true}.
     *
     * <p>Every 5 seconds, during a {@code poll()} call, the client commits the offsets of
     * everything the <i>previous</i> poll returned — whether or not your code finished with
     * them. Crash in between and those records are gone: this is <b>at-most-once</b>.
     *
     * <p>Also uses {@link RangeAssignor} rather than the cooperative one, so Lab 05 can show
     * eager ("stop the world") rebalancing next to incremental rebalancing.
     */
    @Bean
    public ConsumerFactory<String, String> autoCommitConsumerFactory() {
        Map<String, Object> props = baseProps();
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, true);
        props.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, 5_000);
        props.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG, RangeAssignor.class.getName());
        return new DefaultKafkaConsumerFactory<>(props);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> autoCommitListenerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(autoCommitConsumerFactory());
        // With auto-commit on, the container must not also try to commit.
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.RECORD);
        return factory;
    }

    // ------------------------------------------------------------------ read_committed

    /**
     * {@code isolation.level=read_committed} — the missing half of exactly-once.
     *
     * <p>Without it (the default is {@code read_uncommitted}) a consumer happily reads records
     * from transactions that were later <b>aborted</b>. Transactions on the producer alone buy
     * you nothing; both ends have to agree.
     *
     * <p>The cost: a read_committed consumer cannot read past the "last stable offset", so an
     * open transaction blocks it until commit or abort.
     */
    @Bean
    public ConsumerFactory<String, String> readCommittedConsumerFactory() {
        Map<String, Object> props = baseProps();
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        return new DefaultKafkaConsumerFactory<>(props);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> readCommittedListenerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(readCommittedConsumerFactory());
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        return factory;
    }

    // ------------------------------------------------------------------ retry + DLT

    /**
     * For the {@code @RetryableTopic} listener.
     *
     * <p>{@code AckMode.RECORD} lets the container commit after each record returns, and no
     * custom error handler is installed here — {@code @RetryableTopic} installs its own, which
     * forwards failures to the next retry topic rather than blocking the partition.
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> retryListenerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory());
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.RECORD);
        return factory;
    }

    // ------------------------------------------------------------------ manual assignment

    /**
     * A factory for listeners that use {@code @TopicPartition} to pin themselves to specific
     * partitions. That bypasses the group protocol entirely: no coordinator, no rebalancing,
     * no automatic failover. You own those partitions until you stop.
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> manualAssignmentListenerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory());
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        return factory;
    }
}
