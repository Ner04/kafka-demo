package com.learning.kafkademo;

import com.learning.kafkademo.admin.ClusterInspectService;
import com.learning.kafkademo.admin.ClusterModel;
import com.learning.kafkademo.config.Topics;
import com.learning.kafkademo.producer.OrderProducer;
import com.learning.kafkademo.producer.SendReport;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration tests against the <b>real</b> 3-broker cluster from {@code infra/docker-compose.yml}.
 *
 * <p>Skipped unless you ask for them, so {@code mvn test} stays green with nothing running:
 *
 * <pre>
 *   docker compose -f infra/docker-compose.yml up -d
 *   mvn test -Dkafka.it=true
 * </pre>
 *
 * <p>These assertions are the ones worth internalising: three brokers, replication factor 3,
 * every partition led by exactly one of them, and the ISR equal to the replica set when the
 * cluster is healthy.
 */
@SpringBootTest
@EnabledIfSystemProperty(named = "kafka.it", matches = "true")
class LiveClusterTest {

    @Autowired
    ClusterInspectService inspect;

    @Autowired
    OrderProducer producer;

    @Test
    @DisplayName("the cluster has three brokers and exactly one controller")
    void clusterShape() {
        ClusterModel.ClusterInfo cluster = inspect.cluster();
        assertThat(cluster.brokerCount()).isEqualTo(3);
        assertThat(cluster.controllerId()).isNotNull();
        assertThat(cluster.brokers()).filteredOn(ClusterModel.BrokerInfo::controller).hasSize(1);
    }

    @Test
    @DisplayName("every partition of 'orders' has a leader, RF 3, and a full ISR")
    void ordersTopicIsHealthy() {
        ClusterModel.TopicInfo topic = inspect.topic(Topics.ORDERS);
        assertThat(topic.partitionCount()).isEqualTo(3);
        assertThat(topic.replicationFactor()).isEqualTo(3);
        assertThat(topic.underReplicatedPartitions()).isZero();

        for (ClusterModel.PartitionDetail p : topic.partitions()) {
            assertThat(p.offline()).isFalse();
            assertThat(p.leaderId()).isGreaterThanOrEqualTo(0);
            assertThat(p.replicas()).hasSize(3);
            assertThat(p.isr()).containsExactlyElementsOf(p.replicas());
        }
    }

    @Test
    @DisplayName("leadership is spread across brokers, not piled onto one")
    void leadershipIsBalanced() {
        ClusterModel.TopicInfo topic = inspect.topic(Topics.ORDERS);
        List<Integer> leaders = topic.partitions().stream()
                .map(ClusterModel.PartitionDetail::leaderId)
                .distinct()
                .toList();
        assertThat(leaders).hasSizeGreaterThan(1);
    }

    @Test
    @DisplayName("the same key always produces to the same partition")
    void sameKeySamePartition() {
        List<SendReport> reports = producer.sendKeyed("EU", 5);
        assertThat(reports).extracting(SendReport::partition).containsOnly(reports.get(0).partition());
        // ...and offsets advance monotonically within that partition
        for (int i = 1; i < reports.size(); i++) {
            assertThat(reports.get(i).offset()).isGreaterThan(reports.get(i - 1).offset());
        }
    }

    @Test
    @DisplayName("different keys generally spread across partitions")
    void differentKeysSpread() {
        List<SendReport> reports = producer.sendWithCustomPartitioner(
                List.of("EU", "US", "APAC", "LATAM", "EU"));
        // The custom partitioner pins EU to partition 0.
        assertThat(reports.get(0).partition()).isZero();
        assertThat(reports.get(4).partition()).isZero();
        assertThat(reports.get(1).partition()).isNotZero();
    }
}
