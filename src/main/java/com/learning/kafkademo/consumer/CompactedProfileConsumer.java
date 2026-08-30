package com.learning.kafkademo.consumer;

import com.learning.kafkademo.config.Topics;
import com.learning.kafkademo.util.DemoEvent;
import com.learning.kafkademo.util.DemoEventBus;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.util.Collections;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Reading a <b>compacted</b> topic as a materialized key-value view.
 *
 * <p>A compacted topic is a durable map. Replay it from offset 0 and, once you reach the end,
 * the in-memory {@code Map} you built along the way is the current state of every key — because
 * the log cleaner guarantees the latest value for each key is always still there, no matter how
 * old it is. This is exactly how Kafka Streams restores a state store after a restart, and how
 * a consumer group's own offsets survive in {@code __consumer_offsets}.
 *
 * <h2>Tombstones</h2>
 * A record with a {@code null} value means "this key is deleted". Note the signature: this
 * listener takes the raw {@link ConsumerRecord} rather than {@code @Payload String}, because a
 * {@code @Payload} parameter cannot be null and Spring would reject the record before you saw
 * it. Handling tombstones is the most commonly missed part of consuming a compacted topic.
 */
@Component
public class CompactedProfileConsumer {

    private static final Logger log = LoggerFactory.getLogger(CompactedProfileConsumer.class);
    public static final String GROUP = "profiles-materializer";
    public static final String LISTENER_ID = "compacted-profiles";

    private final DemoEventBus bus;
    private final Map<String, String> view = new ConcurrentHashMap<>();

    public CompactedProfileConsumer(DemoEventBus bus) {
        this.bus = bus;
    }

    @KafkaListener(
            id = LISTENER_ID,
            topics = Topics.COMPACTED_PROFILES,
            groupId = GROUP,
            containerFactory = "kafkaListenerContainerFactory")
    public void onMessage(ConsumerRecord<String, String> record, Acknowledgment ack) {
        String key = record.key();

        if (record.value() == null) {
            view.remove(key);
            log.info("[{}] TOMBSTONE p{}@{} key={} -> removed from the view",
                    GROUP, record.partition(), record.offset(), key);
            bus.publish(DemoEvent.consumed(LISTENER_ID, record.topic(), record.partition(),
                    record.offset(), key, GROUP, "TOMBSTONE — key deleted"));
        } else {
            view.put(key, record.value());
            log.info("[{}] UPSERT p{}@{} key={} -> {}",
                    GROUP, record.partition(), record.offset(), key, record.value());
            bus.publish(DemoEvent.consumed(LISTENER_ID, record.topic(), record.partition(),
                    record.offset(), key, GROUP, "upsert into the materialized view"));
        }

        ack.acknowledge();
    }

    /** The current state of the world, rebuilt purely from the log. */
    public Map<String, String> materializedView() {
        return Collections.unmodifiableMap(view);
    }
}
