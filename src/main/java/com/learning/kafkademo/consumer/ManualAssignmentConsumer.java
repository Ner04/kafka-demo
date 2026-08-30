package com.learning.kafkademo.consumer;

import com.learning.kafkademo.config.Topics;
import com.learning.kafkademo.util.DemoEvent;
import com.learning.kafkademo.util.DemoEventBus;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.PartitionOffset;
import org.springframework.kafka.annotation.TopicPartition;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Consuming <b>without</b> a consumer group — {@code assign()} rather than {@code subscribe()}.
 *
 * <p>{@code @TopicPartition} pins this listener to specific partitions by number. There is no
 * group coordinator involved, which means:
 *
 * <ul>
 *   <li><b>no rebalancing</b> — nobody can take these partitions away, and starting a second
 *       instance does not split the work, it duplicates it;</li>
 *   <li><b>no automatic failover</b> — if this process dies, nothing picks the partitions up;</li>
 *   <li><b>you choose where to start</b> — {@code initialOffset = "0"} here means "replay this
 *       partition from the beginning, every single time the app boots", ignoring any committed
 *       offset entirely.</li>
 * </ul>
 *
 * <p>This is the right tool for a narrow set of jobs: replaying a specific partition to debug
 * it, a static one-partition-per-pod deployment, or tooling that needs deterministic ownership.
 * For anything that needs to scale or survive a crash, use a group.
 *
 * <p>Kept stopped by default — start it from the dashboard to replay the topic from offset 0.
 */
@Component
public class ManualAssignmentConsumer {

    private static final Logger log = LoggerFactory.getLogger(ManualAssignmentConsumer.class);
    public static final String LISTENER_ID = "manual-assignment";

    private final DemoEventBus bus;

    public ManualAssignmentConsumer(DemoEventBus bus) {
        this.bus = bus;
    }

    @KafkaListener(
            id = LISTENER_ID,
            // A group id is still needed for offset commits to have somewhere to go, but no
            // group *membership* happens: with topicPartitions there is no coordinator, no
            // join, no assignment protocol.
            groupId = "manual-assignment-group",
            containerFactory = "manualAssignmentListenerFactory",
            autoStartup = "false",
            topicPartitions = @TopicPartition(
                    topic = Topics.ORDERS,
                    partitionOffsets = @PartitionOffset(partition = "0", initialOffset = "0")))
    public void onPartitionZero(ConsumerRecord<String, String> record, Acknowledgment ack) {
        log.info("[manual-assign] p{}@{} key={} value={}",
                record.partition(), record.offset(), record.key(), record.value());
        bus.publish(DemoEvent.consumed(LISTENER_ID, record.topic(), record.partition(),
                record.offset(), record.key(), "(no group — manually assigned)",
                "replaying partition 0 from offset 0"));
        ack.acknowledge();
    }
}
