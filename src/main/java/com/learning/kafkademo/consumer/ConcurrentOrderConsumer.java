package com.learning.kafkademo.consumer;

import com.learning.kafkademo.config.Topics;
import com.learning.kafkademo.util.DemoEvent;
import com.learning.kafkademo.util.DemoEventBus;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.ConsumerSeekAware;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.util.Collection;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Three consumers in one group, and a running commentary on rebalancing.
 *
 * <p>The container factory sets {@code concurrency = 3}, so Spring starts three independent
 * {@code KafkaConsumer}s on three threads, all in group {@code orders-concurrent}. The group
 * coordinator hands each of them one of the three partitions of {@code orders}.
 *
 * <p>Because this bean implements {@link ConsumerSeekAware}, Spring calls
 * {@link #onPartitionsAssigned} every time the group rebalances — which is exactly when you
 * want to be watching.
 *
 * <h2>What triggers a rebalance</h2>
 * <ul>
 *   <li>a consumer joins (you start this listener, or start a second copy of the app);</li>
 *   <li>a consumer leaves cleanly (graceful shutdown sends a LeaveGroup);</li>
 *   <li>a consumer is <b>presumed dead</b> — no heartbeat for {@code session.timeout.ms}, or no
 *       {@code poll()} for {@code max.poll.interval.ms}. The second one is the sneaky case:
 *       your process is alive and healthy, just slow, and Kafka evicts it anyway;</li>
 *   <li>partitions are added to a subscribed topic;</li>
 *   <li>a subscribed topic is created or deleted (with pattern subscriptions).</li>
 * </ul>
 *
 * <p>Started manually — see {@code POST /api/consumers/{id}/start} — so you can watch a
 * rebalance happen on demand instead of only at boot.
 */
@Component
public class ConcurrentOrderConsumer implements ConsumerSeekAware {

    private static final Logger log = LoggerFactory.getLogger(ConcurrentOrderConsumer.class);
    public static final String GROUP = "orders-concurrent";
    public static final String LISTENER_ID = "concurrent-orders";

    private final DemoEventBus bus;

    /** How many records each thread has handled — the visible proof of parallelism. */
    private final Map<String, AtomicLong> perThreadCounts = new ConcurrentHashMap<>();
    /** Current partition assignment per thread, refreshed on every rebalance. */
    private final Map<String, String> assignments = new ConcurrentHashMap<>();

    public ConcurrentOrderConsumer(DemoEventBus bus) {
        this.bus = bus;
    }

    @KafkaListener(
            id = LISTENER_ID,
            topics = Topics.ORDERS,
            groupId = GROUP,
            containerFactory = "concurrentListenerFactory",
            autoStartup = "false")
    public void onMessage(ConsumerRecord<String, String> record, Acknowledgment ack) {
        String thread = Thread.currentThread().getName();
        long n = perThreadCounts.computeIfAbsent(thread, t -> new AtomicLong()).incrementAndGet();

        log.info("[{}] thread={} p{}@{} key={} (#{} on this thread)",
                GROUP, thread, record.partition(), record.offset(), record.key(), n);

        bus.publish(DemoEvent.consumed(LISTENER_ID, record.topic(), record.partition(),
                record.offset(), record.key(), GROUP,
                "handled by " + shortThread(thread) + " (#" + n + ")"));

        ack.acknowledge();
    }

    // ---------------------------------------------------------------- rebalance hooks

    @Override
    public void onPartitionsAssigned(Map<TopicPartition, Long> assigned, ConsumerSeekCallback callback) {
        String thread = Thread.currentThread().getName();
        java.util.List<String> names = new java.util.ArrayList<>();
        for (TopicPartition tp : assigned.keySet()) {
            names.add(tp.topic() + "-" + tp.partition());
        }
        java.util.Collections.sort(names);
        String parts = names.isEmpty()
                ? "(none — more consumers in the group than partitions)"
                : String.join(", ", names);
        assignments.put(thread, parts);

        log.warn("REBALANCE assigned thread={} partitions=[{}] startingOffsets={}", thread, parts, assigned);
        bus.publish(DemoEvent.rebalance(LISTENER_ID, GROUP,
                shortThread(thread) + " was ASSIGNED [" + parts + "]"));
    }

    @Override
    public void onPartitionsRevoked(Collection<TopicPartition> revoked) {
        String thread = Thread.currentThread().getName();
        log.warn("REBALANCE revoked thread={} partitions={}", thread, revoked);
        assignments.remove(thread);
        bus.publish(DemoEvent.rebalance(LISTENER_ID, GROUP,
                shortThread(thread) + " had partitions REVOKED " + revoked));
    }

    public Map<String, Long> countsByThread() {
        Map<String, Long> out = new java.util.LinkedHashMap<>();
        perThreadCounts.forEach((k, v) -> out.put(shortThread(k), v.get()));
        return out;
    }

    public Map<String, String> currentAssignments() {
        Map<String, String> out = new java.util.LinkedHashMap<>();
        assignments.forEach((k, v) -> out.put(shortThread(k), v));
        return out;
    }

    private static String shortThread(String name) {
        int idx = name.lastIndexOf('-');
        return idx > 0 ? "consumer#" + name.substring(idx + 1) : name;
    }
}
