package com.learning.kafkademo.admin;

import com.learning.kafkademo.admin.ClusterModel.BrokerInfo;
import com.learning.kafkademo.admin.ClusterModel.ClusterInfo;
import com.learning.kafkademo.admin.ClusterModel.ConsumerGroupInfo;
import com.learning.kafkademo.admin.ClusterModel.MemberInfo;
import com.learning.kafkademo.admin.ClusterModel.PartitionDetail;
import com.learning.kafkademo.admin.ClusterModel.PartitionLag;
import com.learning.kafkademo.admin.ClusterModel.TopicInfo;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.ConsumerGroupListing;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

/**
 * Everything the dashboard knows about the cluster, read live with {@link AdminClient}.
 *
 * <p>The {@code AdminClient} is the third Kafka client, next to producer and consumer. It is
 * how {@code kafka-topics.sh} and every Kafka UI are implemented — there is no separate
 * management API, no REST admin plane. It speaks the same binary protocol to the same brokers,
 * routing metadata requests to the controller when it needs to.
 *
 * <p>Every method here maps onto a CLI command you should also learn:
 *
 * <pre>
 *   describeCluster()          kafka-broker-api-versions.sh / kafka-metadata-quorum.sh
 *   describeTopics()           kafka-topics.sh --describe
 *   listOffsets()              kafka-get-offsets.sh
 *   listConsumerGroups()       kafka-consumer-groups.sh --list
 *   describeConsumerGroups()   kafka-consumer-groups.sh --describe --group X
 * </pre>
 *
 * <p>All calls are asynchronous ({@link KafkaFuture}); we block with a timeout so a wedged
 * broker degrades the dashboard instead of hanging the HTTP thread forever.
 */
@Service
public class ClusterInspectService {

    private static final Logger log = LoggerFactory.getLogger(ClusterInspectService.class);
    private static final int TIMEOUT_SECONDS = 15;

    private final AdminClient admin;

    public ClusterInspectService(@Value("${spring.kafka.bootstrap-servers}") String bootstrapServers) {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(AdminClientConfig.CLIENT_ID_CONFIG, "kafka-demo-admin");
        // Fail fast so the dashboard shows an error instead of spinning when a broker is down.
        props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 10_000);
        props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 15_000);
        props.put(AdminClientConfig.RETRIES_CONFIG, 3);
        this.admin = AdminClient.create(props);
    }

    @jakarta.annotation.PreDestroy
    public void close() {
        admin.close(java.time.Duration.ofSeconds(5));
    }

    /** Exposed so other beans (and the labs) can drive the AdminClient directly. */
    public AdminClient adminClient() {
        return admin;
    }

    // =======================================================================
    //  CLUSTER: brokers and the controller
    // =======================================================================

    /**
     * Who is in the cluster right now.
     *
     * <p>Also counts, per broker, how many partitions it <b>leads</b> and how many it merely
     * <b>replicates</b>. That distinction is the point: replication spreads copies for safety,
     * but only the leader does work, so an uneven leader distribution is an uneven load.
     */
    public ClusterInfo cluster() {
        return cluster(topics(false));
    }

    /**
     * Same thing, reusing a topic listing you already have — the dashboard polls every few
     * seconds and describing every topic twice per poll is a lot of round trips for nothing.
     */
    public ClusterInfo cluster(List<TopicInfo> knownTopics) {
        DescribeClusterResult result = admin.describeCluster();
        String clusterId = get(result.clusterId());
        Node controller = get(result.controller());
        Collection<Node> nodes = get(result.nodes());

        Map<Integer, int[]> counts = new HashMap<>(); // brokerId -> [leaderCount, replicaCount]
        for (TopicInfo topic : knownTopics) {
            for (PartitionDetail p : topic.partitions()) {
                if (p.leaderId() >= 0) {
                    counts.computeIfAbsent(p.leaderId(), k -> new int[2])[0]++;
                }
                for (Integer replica : p.replicas()) {
                    counts.computeIfAbsent(replica, k -> new int[2])[1]++;
                }
            }
        }

        final Integer controllerId = controller == null || controller.id() < 0 ? null : controller.id();

        List<BrokerInfo> brokers = nodes.stream()
                .sorted(Comparator.comparingInt(Node::id))
                .map(n -> {
                    int[] c = counts.getOrDefault(n.id(), new int[2]);
                    return new BrokerInfo(n.id(), n.host(), n.port(), n.rack(),
                            controllerId != null && controllerId == n.id(), c[0], c[1]);
                })
                .toList();

        return new ClusterInfo(clusterId, controllerId, brokers.size(), brokers);
    }

    // =======================================================================
    //  TOPICS: partitions, leaders, replicas, ISR, offsets
    // =======================================================================

    /** Every topic, with per-partition leadership and offsets. */
    public List<TopicInfo> topics(boolean includeInternal) {
        Set<String> names = get(admin.listTopics(new ListTopicsOptions().listInternal(includeInternal)).names());
        return names.stream()
                .sorted()
                .map(this::topic)
                .toList();
    }

    /** One topic, described in full. */
    public TopicInfo topic(String name) {
        Map<String, TopicDescription> described =
                get(admin.describeTopics(List.of(name)).allTopicNames());
        TopicDescription description = described.get(name);
        if (description == null) {
            throw new IllegalArgumentException("no such topic: " + name);
        }

        // Ask every partition leader for its earliest and latest offsets in two batched calls.
        Map<TopicPartition, OffsetSpec> earliestSpec = new HashMap<>();
        Map<TopicPartition, OffsetSpec> latestSpec = new HashMap<>();
        for (TopicPartitionInfo p : description.partitions()) {
            TopicPartition tp = new TopicPartition(name, p.partition());
            earliestSpec.put(tp, OffsetSpec.earliest());
            latestSpec.put(tp, OffsetSpec.latest());
        }
        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> earliest = get(admin.listOffsets(earliestSpec).all());
        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> latest = get(admin.listOffsets(latestSpec).all());

        List<PartitionDetail> partitions = new ArrayList<>();
        long total = 0;
        int underReplicated = 0;

        for (TopicPartitionInfo p : description.partitions()) {
            TopicPartition tp = new TopicPartition(name, p.partition());
            List<Integer> replicas = p.replicas().stream().map(Node::id).sorted().toList();
            List<Integer> isr = p.isr().stream().map(Node::id).sorted().toList();
            boolean under = isr.size() < replicas.size();
            if (under) {
                underReplicated++;
            }

            long begin = offsetOf(earliest, tp);
            long end = offsetOf(latest, tp);
            // "Approximate" because compaction and retention delete records without moving
            // the offsets of the survivors — offsets are positions, not a count.
            long records = Math.max(0, end - begin);
            total += records;

            Node leader = p.leader();
            partitions.add(new PartitionDetail(
                    p.partition(),
                    leader == null ? -1 : leader.id(),
                    leader == null ? "(offline)" : leader.host() + ":" + leader.port(),
                    replicas,
                    isr,
                    under,
                    leader == null,
                    begin,
                    end,
                    records));
        }

        partitions.sort(Comparator.comparingInt(PartitionDetail::partition));

        int replicationFactor = partitions.isEmpty() ? 0 : partitions.get(0).replicas().size();

        return new TopicInfo(name, description.isInternal(), partitions.size(), replicationFactor,
                total, underReplicated, partitions, topicConfigs(name));
    }

    /** Only the non-default settings — the ones someone deliberately chose. */
    public Map<String, String> topicConfigs(String name) {
        try {
            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, name);
            Map<ConfigResource, Config> configs = get(admin.describeConfigs(List.of(resource)).all());
            Config config = configs.get(resource);
            if (config == null) {
                return Map.of();
            }
            Map<String, String> out = new LinkedHashMap<>();
            config.entries().stream()
                    .filter(e -> !e.isDefault())
                    .sorted(Comparator.comparing(ConfigEntry::name))
                    .forEach(e -> out.put(e.name(), e.value()));
            return out;
        } catch (RuntimeException ex) {
            log.warn("could not read configs for topic {}: {}", name, ex.getMessage());
            return Map.of();
        }
    }

    // =======================================================================
    //  CONSUMER GROUPS: members, assignments, lag
    // =======================================================================

    @SuppressWarnings("deprecation")
    public List<String> groupIds() {
        Collection<ConsumerGroupListing> listings = get(admin.listConsumerGroups().all());
        return listings.stream().map(ConsumerGroupListing::groupId).sorted().toList();
    }

    public List<ConsumerGroupInfo> groups() {
        List<String> ids = groupIds();
        if (ids.isEmpty()) {
            return List.of();
        }
        Map<String, ConsumerGroupDescription> described =
                get(admin.describeConsumerGroups(ids).all());
        List<ConsumerGroupInfo> out = new ArrayList<>();
        for (String id : ids) {
            ConsumerGroupInfo info = toGroupInfo(described.get(id));
            if (info != null) {
                out.add(info);
            }
        }
        return out;
    }

    public ConsumerGroupInfo group(String groupId) {
        Map<String, ConsumerGroupDescription> described =
                get(admin.describeConsumerGroups(List.of(groupId)).all());
        ConsumerGroupDescription description = described.get(groupId);
        if (description == null) {
            throw new IllegalArgumentException("no such consumer group: " + groupId);
        }
        return toGroupInfo(description);
    }

    private ConsumerGroupInfo toGroupInfo(ConsumerGroupDescription description) {
        if (description == null) {
            return null;
        }
        String groupId = description.groupId();

        List<MemberInfo> members = description.members().stream()
                .map(ClusterInspectService::toMemberInfo)
                .sorted(Comparator.comparing(MemberInfo::clientId))
                .toList();

        // The group's committed position per partition — this is literally a read of the
        // internal __consumer_offsets topic, done for you by the coordinator.
        Map<TopicPartition, OffsetAndMetadata> committed =
                get(admin.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata());

        List<PartitionLag> lags = List.of();
        long totalLag = 0;

        if (!committed.isEmpty()) {
            Map<TopicPartition, OffsetSpec> specs = new HashMap<>();
            committed.keySet().forEach(tp -> specs.put(tp, OffsetSpec.latest()));
            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> ends = get(admin.listOffsets(specs).all());

            List<PartitionLag> collected = new ArrayList<>();
            for (Map.Entry<TopicPartition, OffsetAndMetadata> entry : committed.entrySet()) {
                TopicPartition tp = entry.getKey();
                long committedOffset = entry.getValue() == null ? -1 : entry.getValue().offset();
                long end = offsetOf(ends, tp);
                long lag = committedOffset < 0 ? end : Math.max(0, end - committedOffset);
                totalLag += lag;
                collected.add(new PartitionLag(tp.topic(), tp.partition(), committedOffset, end, lag));
            }
            collected.sort(Comparator.comparing(PartitionLag::topic).thenComparingInt(PartitionLag::partition));
            lags = collected;
        }

        Integer coordinatorId = description.coordinator() == null || description.coordinator().id() < 0
                ? null : description.coordinator().id();

        return new ConsumerGroupInfo(
                groupId,
                description.state().toString(),
                description.partitionAssignor(),
                coordinatorId,
                members.size(),
                totalLag,
                members,
                lags);
    }

    private static MemberInfo toMemberInfo(MemberDescription member) {
        List<String> assigned = member.assignment() == null
                ? List.of()
                : member.assignment().topicPartitions().stream()
                .map(tp -> tp.topic() + "-" + tp.partition())
                .sorted()
                .collect(Collectors.toList());
        return new MemberInfo(
                member.consumerId(),
                member.clientId(),
                member.host(),
                member.groupInstanceId().orElse(null),
                assigned);
    }

    // =======================================================================
    //  Helpers
    // =======================================================================

    private static long offsetOf(Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> map,
                                 TopicPartition tp) {
        ListOffsetsResult.ListOffsetsResultInfo info = map.get(tp);
        return info == null ? -1 : info.offset();
    }

    private static <T> T get(KafkaFuture<T> future) {
        try {
            return future.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new KafkaAdminException("interrupted while talking to the cluster", ex);
        } catch (ExecutionException ex) {
            throw new KafkaAdminException(rootMessage(ex), ex);
        } catch (TimeoutException ex) {
            throw new KafkaAdminException(
                    "the cluster did not answer within " + TIMEOUT_SECONDS + "s — is docker compose up?", ex);
        }
    }

    private static String rootMessage(Throwable ex) {
        Throwable cause = ex;
        while (cause.getCause() != null) {
            cause = cause.getCause();
        }
        return cause.getClass().getSimpleName() + ": " + cause.getMessage();
    }

    /** Wraps every AdminClient failure so the web layer can return a clean 503. */
    public static class KafkaAdminException extends RuntimeException {
        public KafkaAdminException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
