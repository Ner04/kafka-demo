package com.learning.kafkademo.admin;

import java.util.List;
import java.util.Map;

/**
 * Plain data shapes for everything the {@code AdminClient} tells us about the cluster.
 *
 * <p>Grouped in one file because they are the vocabulary of a single idea: <b>Kafka's metadata
 * is itself just data</b>, queryable at runtime. Nothing here is Spring-specific — these are
 * direct translations of {@code org.apache.kafka.clients.admin} results.
 */
public final class ClusterModel {

    private ClusterModel() {
    }

    /**
     * A <b>broker</b> is one Kafka server process. It stores partition data on local disk,
     * serves fetch and produce requests, and (in KRaft mode) may also be a controller.
     *
     * <p>The <b>controller</b> is one elected node responsible for cluster metadata: which
     * topics exist, who leads which partition, and running leader elections when a broker
     * dies. It is not a bottleneck for your data — records never flow through it.
     */
    public record BrokerInfo(
            int id,
            String host,
            int port,
            String rack,
            boolean controller,
            int leaderForPartitions,
            int replicaForPartitions) {
    }

    /**
     * One partition, and the three lists that define its health.
     *
     * <ul>
     *   <li><b>leader</b> — the single broker that handles every read and write for this
     *       partition. Followers exist only to copy from it. {@code -1} means no leader, which
     *       means the partition is offline and unavailable.</li>
     *   <li><b>replicas</b> — every broker that is supposed to hold a copy. The first entry is
     *       the "preferred leader"; Kafka tries to hand leadership back to it when it can, to
     *       keep leadership evenly spread.</li>
     *   <li><b>isr</b> — the In-Sync Replicas: the subset of {@code replicas} that has actually
     *       caught up (within {@code replica.lag.time.max.ms}, 30s by default). <b>Only an ISR
     *       member can be elected leader</b> without data loss, and {@code acks=all} means "all
     *       of the ISR", not "all of the replicas".</li>
     * </ul>
     *
     * <p>{@code isr.size() < replicas.size()} is an <b>under-replicated partition</b> — the
     * single most useful alert in Kafka operations. It means you have lost redundancy but not
     * yet availability, i.e. you are one failure away from trouble.
     */
    public record PartitionDetail(
            int partition,
            int leaderId,
            String leaderHost,
            List<Integer> replicas,
            List<Integer> isr,
            boolean underReplicated,
            boolean offline,
            long beginningOffset,
            long endOffset,
            long approximateRecords) {
    }

    /** A topic: a name, a partition count, a replication factor, and some config overrides. */
    public record TopicInfo(
            String name,
            boolean internal,
            int partitionCount,
            int replicationFactor,
            long totalRecords,
            int underReplicatedPartitions,
            List<PartitionDetail> partitions,
            Map<String, String> configs) {
    }

    /** Who is in a consumer group, and what they own right now. */
    public record MemberInfo(
            String memberId,
            String clientId,
            String host,
            String groupInstanceId,
            List<String> assignedPartitions) {
    }

    /**
     * Lag for one (group, topic, partition).
     *
     * <pre>
     *   lag = endOffset (next offset the leader will assign) - committedOffset (group position)
     * </pre>
     *
     * <p>A {@code committedOffset} of -1 means this group has never committed for this
     * partition — it is assigned but has not finished anything yet.
     */
    public record PartitionLag(
            String topic,
            int partition,
            long committedOffset,
            long endOffset,
            long lag) {
    }

    /**
     * A consumer group.
     *
     * <p>{@code state} is worth learning to read:
     * <ul>
     *   <li>{@code Stable} — assignments settled, everyone consuming.</li>
     *   <li>{@code PreparingRebalance} / {@code CompletingRebalance} — membership is changing.
     *       A group stuck here is a sick group.</li>
     *   <li>{@code Empty} — no live members, but the group still exists and still remembers
     *       its committed offsets. This is what you want before resetting offsets.</li>
     *   <li>{@code Dead} — gone; offsets expired or the group was deleted.</li>
     * </ul>
     */
    public record ConsumerGroupInfo(
            String groupId,
            String state,
            String partitionAssignor,
            Integer coordinatorId,
            int memberCount,
            long totalLag,
            List<MemberInfo> members,
            List<PartitionLag> lags) {
    }

    /** The whole picture, as the dashboard renders it. */
    public record ClusterInfo(
            String clusterId,
            Integer controllerId,
            int brokerCount,
            List<BrokerInfo> brokers) {
    }
}
