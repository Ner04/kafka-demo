package com.learning.kafkademo.partition;

import org.apache.kafka.clients.producer.Partitioner;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.PartitionInfo;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

/**
 * A custom {@link Partitioner}: business rules deciding which partition a record lands in.
 *
 * <h2>How Kafka picks a partition, by default</h2>
 * <ol>
 *   <li>If the producer explicitly passed a partition number — use it, no questions asked.</li>
 *   <li>Else if the record has a key — {@code murmur2(keyBytes) % numPartitions}.
 *       Deterministic, so <b>the same key always lands in the same partition</b>, which is
 *       exactly how Kafka gives you per-key ordering.</li>
 *   <li>Else (null key) — the "sticky" partitioner: fill one partition's batch, then switch.
 *       Not round-robin per record; round-robin per <i>batch</i>, which is much faster.</li>
 * </ol>
 *
 * <h2>Why override it</h2>
 * The default hash is uniform over keys, not over <i>traffic</i>. If one key is 80% of your
 * volume you get a hot partition, and one consumer in the group does 80% of the work while
 * the others idle. A custom partitioner is how you isolate that.
 *
 * <p>This one dedicates <b>partition 0 to the VIP region</b> ({@code "EU"}) and spreads
 * everything else over the remaining partitions. So a slow EU consumer can never be
 * head-of-line blocked by the rest of the world, and vice versa.
 *
 * <p>The catch, and it is the same catch as the default partitioner: this mapping is a function
 * of {@code numPartitions}. <b>Add partitions to the topic and existing keys move</b>, breaking
 * ordering across the boundary. That is why "you can add partitions but you can never take them
 * away, and adding them is not free" is one of the load-bearing facts about Kafka.
 *
 * <p>Wired up in {@code KafkaProducerConfig.customPartitionerProducerFactory()} via
 * {@code ProducerConfig.PARTITIONER_CLASS_CONFIG}.
 */
public class RegionPartitioner implements Partitioner {

    private static final String VIP_REGION = "EU";
    private static final int VIP_PARTITION = 0;

    @Override
    public void configure(Map<String, ?> configs) {
        // Producer configs are passed here, so a real partitioner can be tuned from properties.
    }

    @Override
    public int partition(String topic, Object key, byte[] keyBytes,
                         Object value, byte[] valueBytes, Cluster cluster) {

        List<PartitionInfo> partitions = cluster.partitionsForTopic(topic);
        int numPartitions = partitions.size();

        if (numPartitions <= 1) {
            return 0;
        }

        // No key: spread over the non-VIP partitions.
        if (keyBytes == null) {
            return VIP_PARTITION == 0
                    ? 1 + (int) (Math.random() * (numPartitions - 1))
                    : (int) (Math.random() * numPartitions);
        }

        String k = new String(keyBytes, StandardCharsets.UTF_8);

        if (k.startsWith(VIP_REGION)) {
            return VIP_PARTITION;
        }

        // Everything else: hash across partitions 1..n-1, never touching the VIP partition.
        int nonVipCount = numPartitions - 1;
        int bucket = Math.floorMod(k.hashCode(), nonVipCount);
        return bucket + 1;
    }

    @Override
    public void close() {
        // Release anything configure() opened. Called when the producer closes.
    }
}
