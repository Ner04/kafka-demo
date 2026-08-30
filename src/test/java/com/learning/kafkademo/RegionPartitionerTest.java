package com.learning.kafkademo;

import com.learning.kafkademo.partition.RegionPartitioner;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A pure unit test — no broker, no Docker, no Spring context.
 *
 * <p>Worth noticing on its own: a {@code Partitioner} is given a {@link Cluster} snapshot and
 * nothing else, so it is trivially testable. Partition-routing logic is business logic, and it
 * deserves tests like any other.
 */
class RegionPartitionerTest {

    private static final String TOPIC = "orders";

    private final RegionPartitioner partitioner = new RegionPartitioner();

    @Test
    @DisplayName("EU keys always land on the dedicated VIP partition")
    void euGoesToPartitionZero() {
        Cluster cluster = clusterWith(3);
        for (String key : List.of("EU", "EU-123", "EU-anything")) {
            assertThat(partition(cluster, key)).isZero();
        }
    }

    @Test
    @DisplayName("non-EU keys never touch the VIP partition")
    void othersAvoidPartitionZero() {
        Cluster cluster = clusterWith(3);
        for (String key : List.of("US", "APAC", "LATAM", "US-9", "APAC-42")) {
            assertThat(partition(cluster, key)).isBetween(1, 2);
        }
    }

    @Test
    @DisplayName("the same key always maps to the same partition — this is what gives ordering")
    void isDeterministic() {
        Cluster cluster = clusterWith(3);
        int first = partition(cluster, "US-42");
        for (int i = 0; i < 100; i++) {
            assertThat(partition(cluster, "US-42")).isEqualTo(first);
        }
    }

    @Test
    @DisplayName("a single-partition topic has only one possible answer")
    void singlePartitionTopic() {
        assertThat(partition(clusterWith(1), "US")).isZero();
    }

    @Test
    @DisplayName("adding partitions moves existing keys — the cost of resizing a topic")
    void resizingBreaksStickiness() {
        String key = "US-42";
        int before = partition(clusterWith(3), key);
        int after = partition(clusterWith(6), key);
        // Not asserting they differ (they might collide by luck), only that the mapping is a
        // function of the partition count — which is exactly why you cannot resize a topic
        // without thinking about ordering.
        assertThat(before).isBetween(1, 2);
        assertThat(after).isBetween(1, 5);
    }

    private int partition(Cluster cluster, String key) {
        return partitioner.partition(TOPIC, key, key.getBytes(StandardCharsets.UTF_8),
                null, null, cluster);
    }

    private static Cluster clusterWith(int partitionCount) {
        Node node = new Node(1, "localhost", 9092);
        List<PartitionInfo> partitions = new ArrayList<>();
        for (int i = 0; i < partitionCount; i++) {
            partitions.add(new PartitionInfo(TOPIC, i, node, new Node[]{node}, new Node[]{node}));
        }
        return new Cluster("test-cluster", List.of(node), partitions, Set.of(), Set.of());
    }
}
