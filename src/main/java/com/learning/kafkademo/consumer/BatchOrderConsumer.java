package com.learning.kafkademo.consumer;

import com.learning.kafkademo.config.Topics;
import com.learning.kafkademo.util.DemoEvent;
import com.learning.kafkademo.util.DemoEventBus;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * A batch listener: your method is handed everything one {@code poll()} returned.
 *
 * <p>This is the shape you want when downstream work amortises — one bulk insert instead of 500
 * single-row inserts, one HTTP call instead of 500. Throughput can improve by an order of
 * magnitude for exactly the same Kafka setup.
 *
 * <p>The trade-off is failure granularity. Acknowledging commits the whole list, so a failure
 * on record 400 of 500 replays all 500. If that matters, you either make processing idempotent
 * (the usual answer) or fall back to record-by-record.
 *
 * <p>Note how the log groups records by partition: one poll routinely returns records from
 * several partitions at once, interleaved. Ordering holds <i>within</i> each partition's slice,
 * never across the batch as a whole. Reading a batch as if it were ordered is a classic bug.
 */
@Component
public class BatchOrderConsumer {

    private static final Logger log = LoggerFactory.getLogger(BatchOrderConsumer.class);
    public static final String GROUP = "orders-batch";
    public static final String LISTENER_ID = "batch-orders";

    private final DemoEventBus bus;

    public BatchOrderConsumer(DemoEventBus bus) {
        this.bus = bus;
    }

    @KafkaListener(
            id = LISTENER_ID,
            topics = Topics.ORDERS,
            groupId = GROUP,
            containerFactory = "batchListenerFactory",
            autoStartup = "false")
    public void onBatch(List<ConsumerRecord<String, String>> records, Acknowledgment ack) {
        if (records.isEmpty()) {
            return;
        }

        // Group by partition so the per-partition ordering is visible.
        Map<Integer, String> spans = new LinkedHashMap<>();
        for (ConsumerRecord<String, String> record : records) {
            spans.merge(record.partition(),
                    record.offset() + ".." + record.offset(),
                    (existing, incoming) -> existing.split("\\.\\.")[0] + ".." + record.offset());
        }

        log.info("[{}] batch of {} records; per-partition offset spans: {}",
                GROUP, records.size(), spans);

        bus.publish(DemoEvent.consumed(LISTENER_ID, Topics.ORDERS, null, null, null, GROUP,
                "batch of " + records.size() + " records, offsets " + spans));

        // One commit for the entire batch.
        ack.acknowledge();
    }

    /**
     * Not wired up — kept as a reference. Spring can also hand you the raw
     * {@link ConsumerRecords}, which preserves the per-partition structure natively via
     * {@code records.partitions()} and {@code records.records(topicPartition)}.
     */
    @SuppressWarnings("unused")
    private void alternativeSignature(ConsumerRecords<String, String> records) {
        for (var tp : records.partitions()) {
            List<ConsumerRecord<String, String>> forPartition = records.records(tp);
            log.debug("{} -> {} records", tp, forPartition.size());
        }
    }
}
