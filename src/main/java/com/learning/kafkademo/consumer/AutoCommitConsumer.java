package com.learning.kafkademo.consumer;

import com.learning.kafkademo.config.Topics;
import com.learning.kafkademo.util.DemoEvent;
import com.learning.kafkademo.util.DemoEventBus;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * The at-most-once consumer, shown so you can recognise it in the wild.
 *
 * <p>Its factory sets {@code enable.auto.commit=true} with a 5 second interval. There is no
 * {@code Acknowledgment} parameter, because there is nothing to acknowledge: the client commits
 * on a timer, during {@code poll()}, for whatever the <i>previous</i> poll returned — finished
 * or not.
 *
 * <p>So the failure mode is: poll returns 50 records, the client commits offset+50, your code
 * crashes on record 3, and records 3 to 50 are never processed and never redelivered. That is
 * <b>at-most-once</b>, and it is the default configuration of a raw {@code KafkaConsumer}.
 *
 * <p>It also uses {@link org.apache.kafka.clients.consumer.RangeAssignor} instead of the
 * cooperative assignor, so this group does eager, "stop the world" rebalancing: on any
 * membership change every consumer drops every partition, then they are redistributed.
 *
 * <p>Kept stopped by default; start it from the dashboard for Lab 05.
 */
@Component
public class AutoCommitConsumer {

    private static final Logger log = LoggerFactory.getLogger(AutoCommitConsumer.class);
    public static final String GROUP = "orders-autocommit";
    public static final String LISTENER_ID = "autocommit-orders";

    private final DemoEventBus bus;

    public AutoCommitConsumer(DemoEventBus bus) {
        this.bus = bus;
    }

    @KafkaListener(
            id = LISTENER_ID,
            topics = Topics.ORDERS,
            groupId = GROUP,
            containerFactory = "autoCommitListenerFactory",
            autoStartup = "false")
    public void onMessage(ConsumerRecord<String, String> record) {
        log.info("[{}] p{}@{} key={} (offset will be committed on a 5s timer, "
                        + "whether or not this method succeeds)",
                GROUP, record.partition(), record.offset(), record.key());

        bus.publish(DemoEvent.consumed(LISTENER_ID, record.topic(), record.partition(),
                record.offset(), record.key(), GROUP, "auto-commit — at-most-once"));
    }
}
