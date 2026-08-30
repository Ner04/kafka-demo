package com.learning.kafkademo.web;

import com.learning.kafkademo.admin.ClusterInspectService;
import com.learning.kafkademo.admin.ClusterModel;
import com.learning.kafkademo.consumer.CompactedProfileConsumer;
import com.learning.kafkademo.consumer.ConcurrentOrderConsumer;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

/**
 * Read-only views of the cluster. Everything here is an {@code AdminClient} call underneath —
 * the same information {@code kafka-topics.sh --describe} would print, as JSON.
 *
 * <pre>
 *   GET /api/cluster            brokers, which one is the controller, leader counts
 *   GET /api/topics             every topic with per-partition leader / replicas / ISR
 *   GET /api/topics/{name}      one topic in detail, including non-default configs
 *   GET /api/groups             every consumer group with members and total lag
 *   GET /api/groups/{id}        one group: who owns which partition, and lag per partition
 *   GET /api/overview           everything at once (what the dashboard polls)
 * </pre>
 */
@RestController
@RequestMapping("/api")
public class ClusterController {

    private final ClusterInspectService inspect;
    private final ConcurrentOrderConsumer concurrentConsumer;
    private final CompactedProfileConsumer profileConsumer;

    public ClusterController(ClusterInspectService inspect,
                             ConcurrentOrderConsumer concurrentConsumer,
                             CompactedProfileConsumer profileConsumer) {
        this.inspect = inspect;
        this.concurrentConsumer = concurrentConsumer;
        this.profileConsumer = profileConsumer;
    }

    @GetMapping("/cluster")
    public ClusterModel.ClusterInfo cluster() {
        return inspect.cluster();
    }

    @GetMapping("/topics")
    public List<ClusterModel.TopicInfo> topics(
            @RequestParam(defaultValue = "false") boolean includeInternal) {
        return inspect.topics(includeInternal);
    }

    @GetMapping("/topics/{name}")
    public ClusterModel.TopicInfo topic(@PathVariable String name) {
        return inspect.topic(name);
    }

    @GetMapping("/groups")
    public List<ClusterModel.ConsumerGroupInfo> groups() {
        return inspect.groups();
    }

    @GetMapping("/groups/{groupId}")
    public ClusterModel.ConsumerGroupInfo group(@PathVariable String groupId) {
        return inspect.group(groupId);
    }

    /** One call for the dashboard, so it makes one request per refresh instead of four. */
    @GetMapping("/overview")
    public Map<String, Object> overview(@RequestParam(defaultValue = "false") boolean includeInternal) {
        List<ClusterModel.TopicInfo> topics = inspect.topics(includeInternal);
        return Map.of(
                "cluster", inspect.cluster(topics),
                "topics", topics,
                "groups", inspect.groups(),
                "threadCounts", concurrentConsumer.countsByThread(),
                "threadAssignments", concurrentConsumer.currentAssignments());
    }

    /**
     * The compacted topic, rebuilt in memory from the log. Add and delete profiles and watch
     * this view follow — including tombstones removing keys.
     */
    @GetMapping("/materialized-profiles")
    public Map<String, String> materializedProfiles() {
        return profileConsumer.materializedView();
    }
}
