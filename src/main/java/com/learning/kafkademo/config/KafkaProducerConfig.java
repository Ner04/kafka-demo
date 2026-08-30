package com.learning.kafkademo.config;

import com.learning.kafkademo.partition.RegionPartitioner;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.serializer.JsonSerializer;

import java.util.HashMap;
import java.util.Map;

/**
 * Five producers, one per durability/behaviour profile, so you can compare them side by side.
 *
 * <h2>What a producer actually does</h2>
 * <ol>
 *   <li>Serializes key and value to {@code byte[]}.</li>
 *   <li>Asks the <b>partitioner</b> which partition to target.</li>
 *   <li>Appends the record to an in-memory <b>batch</b> for that (topic, partition).</li>
 *   <li>A background I/O thread ships full-or-expired batches to the broker that is the
 *       <b>leader</b> of that partition — never to a follower.</li>
 *   <li>The leader appends to its log, replicates, and replies with the assigned
 *       <b>offset</b>, which comes back in {@code RecordMetadata}.</li>
 * </ol>
 *
 * <p>So {@code send()} is asynchronous by nature: it returns a future the moment the record is
 * buffered, long before the broker has seen it. Everything about producer reliability is about
 * what happens between steps 4 and 5.
 *
 * <h2>The acks setting, in one table</h2>
 * <pre>
 *   acks=0    fire and forget. Never waits, never retries a lost record. Fastest, lossy.
 *   acks=1    leader wrote it to its own log. If the leader dies before followers copy
 *             it, the record is gone — the classic "silent data loss" window.
 *   acks=all  leader waits for every in-sync replica. Combined with the topic's
 *             min.insync.replicas=2 this is the durable setting.
 * </pre>
 *
 * <p><b>acks=all is not exactly-once.</b> If the ack is lost on the way back, the producer
 * retries and you get a duplicate — unless {@code enable.idempotence=true}, which makes the
 * broker de-duplicate using a producer id + per-partition sequence number.
 */
@Configuration
public class KafkaProducerConfig {

    private final String bootstrapServers;

    public KafkaProducerConfig(@Value("${spring.kafka.bootstrap-servers}") String bootstrapServers) {
        this.bootstrapServers = bootstrapServers;
    }

    /** Settings every profile below shares. */
    private Map<String, Object> baseProps() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        // Don't stamp the Java class name into a header. Type info in headers couples your
        // consumers to your producer's package layout — a real-world footgun.
        props.put(JsonSerializer.ADD_TYPE_INFO_HEADERS, false);
        // Wait up to 20ms to fill a batch. Batching is per (topic, partition) and is the
        // single biggest throughput lever. 0 = send immediately, worse throughput.
        props.put(ProducerConfig.LINGER_MS_CONFIG, 20);
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 32 * 1024);
        // Total memory the producer may use to buffer un-sent records. When it fills,
        // send() BLOCKS for up to max.block.ms — back-pressure, not an exception.
        props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 32 * 1024 * 1024);
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 10_000);
        // snappy/lz4/zstd shrink batches on the wire AND on disk — brokers store them
        // compressed. Usually a free win on JSON. The codec libraries come in
        // transitively with kafka-clients; "gzip" is the JDK-native fallback if you
        // ever hit a missing-native-library error on an unusual platform.
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy");
        props.put(ProducerConfig.CLIENT_ID_CONFIG, "kafka-demo-producer");
        return props;
    }

    // ---------------------------------------------------------------- safe (default)

    /**
     * The default producer: {@code acks=all} + idempotence. This is what you should use
     * unless you have measured a reason not to.
     *
     * <p>{@code enable.idempotence=true} silently forces {@code acks=all},
     * {@code retries=Integer.MAX_VALUE} and {@code max.in.flight<=5}. It is free — turn it on.
     */
    @Bean
    @Primary
    public ProducerFactory<String, Object> safeProducerFactory() {
        Map<String, Object> props = baseProps();
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        // Total time send() may spend retrying before failing the future.
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 120_000);
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 30_000);
        return new DefaultKafkaProducerFactory<>(props);
    }

    @Bean
    @Primary
    public KafkaTemplate<String, Object> kafkaTemplate(ProducerFactory<String, Object> safeProducerFactory) {
        KafkaTemplate<String, Object> template = new KafkaTemplate<>(safeProducerFactory);
        // Turns on the ProducerListener logging + micrometer observation hooks.
        template.setObservationEnabled(true);
        return template;
    }

    // ---------------------------------------------------------------- acks=0

    /** acks=0: the send future completes as soon as the bytes hit the socket. Data loss is expected. */
    @Bean
    public ProducerFactory<String, Object> fireAndForgetProducerFactory() {
        Map<String, Object> props = baseProps();
        props.put(ProducerConfig.ACKS_CONFIG, "0");
        // Idempotence requires acks=all, so it must be switched off explicitly here or
        // the client refuses to start with a ConfigException.
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, false);
        props.put(ProducerConfig.RETRIES_CONFIG, 0);
        props.put(ProducerConfig.CLIENT_ID_CONFIG, "kafka-demo-producer-acks0");
        return new DefaultKafkaProducerFactory<>(props);
    }

    @Bean
    public KafkaTemplate<String, Object> fireAndForgetTemplate(
            ProducerFactory<String, Object> fireAndForgetProducerFactory) {
        return new KafkaTemplate<>(fireAndForgetProducerFactory);
    }

    // ---------------------------------------------------------------- acks=1

    /** acks=1: leader-only durability. Fast, and loses data exactly when a leader crashes. */
    @Bean
    public ProducerFactory<String, Object> leaderAckProducerFactory() {
        Map<String, Object> props = baseProps();
        props.put(ProducerConfig.ACKS_CONFIG, "1");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, false);
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.CLIENT_ID_CONFIG, "kafka-demo-producer-acks1");
        return new DefaultKafkaProducerFactory<>(props);
    }

    @Bean
    public KafkaTemplate<String, Object> leaderAckTemplate(
            ProducerFactory<String, Object> leaderAckProducerFactory) {
        return new KafkaTemplate<>(leaderAckProducerFactory);
    }

    // ---------------------------------------------------------------- custom partitioner

    /** Uses {@link RegionPartitioner} instead of the default key-hash partitioner. */
    @Bean
    public ProducerFactory<String, Object> customPartitionerProducerFactory() {
        Map<String, Object> props = baseProps();
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.PARTITIONER_CLASS_CONFIG, RegionPartitioner.class.getName());
        props.put(ProducerConfig.CLIENT_ID_CONFIG, "kafka-demo-producer-custom-partitioner");
        return new DefaultKafkaProducerFactory<>(props);
    }

    @Bean
    public KafkaTemplate<String, Object> customPartitionerTemplate(
            ProducerFactory<String, Object> customPartitionerProducerFactory) {
        return new KafkaTemplate<>(customPartitionerProducerFactory);
    }

    // ---------------------------------------------------------------- transactional

    /**
     * A <b>transactional</b> producer — the write half of exactly-once semantics.
     *
     * <p>Setting a {@code transactional.id} makes the producer register with a transaction
     * coordinator on the cluster. Records written inside a transaction are physically appended
     * to the log immediately, but carry a marker; consumers running with
     * {@code isolation.level=read_committed} skip them until a commit marker arrives.
     *
     * <p>The {@code transactional.id} also fences zombies: if an old instance with the same id
     * comes back from a GC pause, the coordinator rejects its writes.
     *
     * <p>Spring appends a suffix per producer, so the prefix is what you configure.
     */
    @Bean
    public ProducerFactory<String, Object> transactionalProducerFactory() {
        Map<String, Object> props = baseProps();
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.CLIENT_ID_CONFIG, "kafka-demo-producer-tx");
        DefaultKafkaProducerFactory<String, Object> factory = new DefaultKafkaProducerFactory<>(props);
        factory.setTransactionIdPrefix("kafka-demo-tx-");
        return factory;
    }

    @Bean
    public KafkaTemplate<String, Object> transactionalKafkaTemplate(
            ProducerFactory<String, Object> transactionalProducerFactory) {
        return new KafkaTemplate<>(transactionalProducerFactory);
    }
}
