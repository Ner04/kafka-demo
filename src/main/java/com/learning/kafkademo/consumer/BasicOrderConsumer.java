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

import java.nio.charset.StandardCharsets;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

/**
 * The plainest possible consumer, and the one to read first.
 *
 * <p>It takes the whole {@link ConsumerRecord} rather than just the value, because the envelope
 * is where all the interesting information lives: which partition the record came from, its
 * offset in that partition, its key, its timestamp and its headers.
 *
 * <h2>Group id</h2>
 * {@code groupId = "orders-basic"} is the single most consequential string here. It is the
 * identity under which offsets are committed. Change it and this consumer forgets everything it
 * has read and (with {@code auto.offset.reset=earliest}) replays the topic from the beginning.
 * Two processes sharing a group id split the partitions; two processes with different group ids
 * each get every record.
 *
 * <h2>Acknowledgment</h2>
 * With {@code AckMode.MANUAL_IMMEDIATE}, calling {@code ack.acknowledge()} commits this
 * record's offset (technically offset + 1, "where to resume") to the internal
 * {@code __consumer_offsets} topic. We call it <b>after</b> the work, which is what makes this
 * at-least-once: crash before the ack, and the record is delivered again.
 */
@Component
public class BasicOrderConsumer {

    private static final Logger log = LoggerFactory.getLogger(BasicOrderConsumer.class);
    public static final String GROUP = "orders-basic";

    private final DemoEventBus bus;

    public BasicOrderConsumer(DemoEventBus bus) {
        this.bus = bus;
    }

    @KafkaListener(
            id = "basic-orders",
            topics = Topics.ORDERS,
            groupId = GROUP,
            containerFactory = "kafkaListenerContainerFactory")
    public void onMessage(ConsumerRecord<String, String> record, Acknowledgment ack) {

        String headers = StreamSupport.stream(record.headers().spliterator(), false)
                .map(h -> h.key() + "=" + new String(h.value(), StandardCharsets.UTF_8))
                .collect(Collectors.joining(", "));

        log.info("[{}] topic={} partition={} offset={} key={} ts={} headers=[{}] value={}",
                GROUP, record.topic(), record.partition(), record.offset(),
                record.key(), record.timestamp(), headers, record.value());

        bus.publish(DemoEvent.consumed("basic-orders", record.topic(), record.partition(),
                record.offset(), record.key(), GROUP, record.value()));

        // Commit only now that the work is genuinely done.
        // Move this line to the TOP of the method and you have converted the consumer from
        // at-least-once to at-most-once. That one line is the whole difference.
        ack.acknowledge();
    }
}
