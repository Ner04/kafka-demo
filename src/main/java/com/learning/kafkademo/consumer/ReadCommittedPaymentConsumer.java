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

/**
 * The read side of exactly-once.
 *
 * <p>Two listeners, same topic, same records — different {@code isolation.level}:
 *
 * <ul>
 *   <li>{@link #onCommittedOnly} runs with {@code read_committed}. It only ever sees records
 *       from transactions that committed.</li>
 *   <li>{@link #onEverything} runs with the default {@code read_uncommitted}. It sees records
 *       from aborted transactions too, indistinguishable from real ones.</li>
 * </ul>
 *
 * <p>Run {@code POST /api/produce/transactional?fail=true} and watch only the second one react.
 * That difference is the entire practical meaning of "transactions in Kafka": the producer
 * marks the records, and it is the <b>consumer's</b> configuration that decides whether the
 * marks are honoured. A team that turns on transactions and forgets this setting has bought
 * nothing.
 *
 * <p>One consequence worth knowing: a read_committed consumer cannot read past the
 * <b>last stable offset</b> — the point where the oldest open transaction begins. A producer
 * that opens a transaction and stalls will freeze read_committed consumers, even for records
 * written after it by other producers.
 */
@Component
public class ReadCommittedPaymentConsumer {

    private static final Logger log = LoggerFactory.getLogger(ReadCommittedPaymentConsumer.class);
    public static final String COMMITTED_GROUP = "payments-read-committed";
    public static final String UNCOMMITTED_GROUP = "payments-read-uncommitted";

    private final DemoEventBus bus;

    public ReadCommittedPaymentConsumer(DemoEventBus bus) {
        this.bus = bus;
    }

    @KafkaListener(
            id = "payments-read-committed",
            topics = Topics.PAYMENTS,
            groupId = COMMITTED_GROUP,
            containerFactory = "readCommittedListenerFactory")
    public void onCommittedOnly(ConsumerRecord<String, String> record, Acknowledgment ack) {
        log.info("[read_committed] p{}@{} key={} value={}",
                record.partition(), record.offset(), record.key(), record.value());
        bus.publish(DemoEvent.consumed("payments-read-committed", record.topic(), record.partition(),
                record.offset(), record.key(), COMMITTED_GROUP,
                "read_committed — this record is from a COMMITTED transaction"));
        ack.acknowledge();
    }

    @KafkaListener(
            id = "payments-read-uncommitted",
            topics = Topics.PAYMENTS,
            groupId = UNCOMMITTED_GROUP,
            containerFactory = "kafkaListenerContainerFactory")
    public void onEverything(ConsumerRecord<String, String> record, Acknowledgment ack) {
        log.info("[read_uncommitted] p{}@{} key={} value={}",
                record.partition(), record.offset(), record.key(), record.value());
        bus.publish(DemoEvent.consumed("payments-read-uncommitted", record.topic(), record.partition(),
                record.offset(), record.key(), UNCOMMITTED_GROUP,
                "read_uncommitted — visible even if its transaction is later aborted"));
        ack.acknowledge();
    }
}
