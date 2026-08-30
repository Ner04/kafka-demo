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
 * Time travel: moving a consumer's position around inside the log.
 *
 * <p>This is the capability that makes Kafka different from a message queue. Records are not
 * removed when they are read; a consumer group's position is just a number stored in
 * {@code __consumer_offsets}. Change the number and you change what happens next. Nothing is
 * destroyed, nothing is re-sent by the broker — you simply start fetching from a different
 * place in a file that was always there.
 *
 * <p>Three things you can do, all exposed over REST:
 * <ul>
 *   <li><b>seek to beginning</b> — reprocess everything still within the retention window.
 *       This is how you rebuild a broken cache, or replay events through fixed business logic.</li>
 *   <li><b>seek to an offset</b> — surgical: skip a poison record, or rewind past a bad deploy.</li>
 *   <li><b>seek to a timestamp</b> — "put me back to 09:00 today". Kafka indexes records by
 *       timestamp, so it resolves this to the first offset at or after that instant. This is
 *       what you actually want during an incident, because you know when things went wrong,
 *       not at which offset.</li>
 * </ul>
 *
 * <p>Seeks requested from another thread (a REST call, here) are queued and applied by the
 * consumer thread on its next {@code poll()} — the Kafka consumer is not thread-safe, and
 * Spring is careful about that on your behalf.
 */
@Component
public class SeekableConsumer implements ConsumerSeekAware {

    private static final Logger log = LoggerFactory.getLogger(SeekableConsumer.class);
    public static final String GROUP = "orders-seekable";
    public static final String LISTENER_ID = "seekable-orders";

    private final DemoEventBus bus;
    private final Map<TopicPartition, ConsumerSeekCallback> callbacks = new ConcurrentHashMap<>();
    private final AtomicLong processed = new AtomicLong();

    public SeekableConsumer(DemoEventBus bus) {
        this.bus = bus;
    }

    @KafkaListener(
            id = LISTENER_ID,
            topics = Topics.ORDERS,
            groupId = GROUP,
            containerFactory = "kafkaListenerContainerFactory",
            autoStartup = "false")
    public void onMessage(ConsumerRecord<String, String> record, Acknowledgment ack) {
        long n = processed.incrementAndGet();
        log.info("[{}] p{}@{} key={} (#{} since start)",
                GROUP, record.partition(), record.offset(), record.key(), n);
        bus.publish(DemoEvent.consumed(LISTENER_ID, record.topic(), record.partition(),
                record.offset(), record.key(), GROUP, "record #" + n + " since this consumer started"));
        ack.acknowledge();
    }

    // ---------------------------------------------------------------- seek plumbing

    @Override
    public void onPartitionsAssigned(Map<TopicPartition, Long> assignments, ConsumerSeekCallback callback) {
        assignments.keySet().forEach(tp -> callbacks.put(tp, callback));
        log.info("[{}] assigned {} — seek API is now available for these partitions",
                GROUP, assignments.keySet());
        bus.publish(DemoEvent.rebalance(LISTENER_ID, GROUP,
                "assigned " + assignments.keySet() + "; seek endpoints are live"));
    }

    @Override
    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
        partitions.forEach(callbacks::remove);
    }

    // ---------------------------------------------------------------- public seek API

    /** Replay everything still retained, from offset 0 of every assigned partition. */
    public String seekToBeginning() {
        if (callbacks.isEmpty()) {
            return "no partitions assigned — start the '" + LISTENER_ID + "' listener first";
        }
        callbacks.forEach((tp, cb) -> cb.seekToBeginning(tp.topic(), tp.partition()));
        processed.set(0);
        bus.publish(DemoEvent.info(LISTENER_ID, "seek to BEGINNING on " + callbacks.keySet()));
        return "will replay from the start of: " + callbacks.keySet();
    }

    /** Skip to the end — abandon the backlog, only process what arrives from now on. */
    public String seekToEnd() {
        if (callbacks.isEmpty()) {
            return "no partitions assigned — start the '" + LISTENER_ID + "' listener first";
        }
        callbacks.forEach((tp, cb) -> cb.seekToEnd(tp.topic(), tp.partition()));
        bus.publish(DemoEvent.info(LISTENER_ID, "seek to END on " + callbacks.keySet()));
        return "skipped to the end of: " + callbacks.keySet();
    }

    /** Jump one partition to an exact position. */
    public String seekTo(int partition, long offset) {
        TopicPartition tp = new TopicPartition(Topics.ORDERS, partition);
        ConsumerSeekCallback cb = callbacks.get(tp);
        if (cb == null) {
            return "partition " + partition + " is not assigned to this consumer right now";
        }
        cb.seek(tp.topic(), tp.partition(), offset);
        bus.publish(DemoEvent.info(LISTENER_ID, "seek " + tp + " -> offset " + offset));
        return "seeking " + tp + " to offset " + offset;
    }

    /**
     * "Take me back to this moment." Kafka resolves the timestamp to the first offset at or
     * after it, using the time index it maintains alongside each log segment.
     */
    public String seekToTimestamp(long epochMillis) {
        if (callbacks.isEmpty()) {
            return "no partitions assigned — start the '" + LISTENER_ID + "' listener first";
        }
        callbacks.forEach((tp, cb) -> cb.seekToTimestamp(tp.topic(), tp.partition(), epochMillis));
        bus.publish(DemoEvent.info(LISTENER_ID,
                "seek to TIMESTAMP " + java.time.Instant.ofEpochMilli(epochMillis)));
        return "rewinding to " + java.time.Instant.ofEpochMilli(epochMillis) + " on " + callbacks.keySet();
    }

    public Collection<TopicPartition> assignedPartitions() {
        return callbacks.keySet();
    }
}
