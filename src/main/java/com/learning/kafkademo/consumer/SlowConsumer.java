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
 * A deliberately slow consumer, for watching <b>consumer lag</b> appear.
 *
 * <p>Lag is the simplest and most important Kafka metric there is:
 *
 * <pre>
 *   lag(partition) = log end offset (latest record) - committed offset (this group's position)
 * </pre>
 *
 * <p>It is measured <b>per partition, per group</b>. Growing lag means production outpaces
 * consumption; flat non-zero lag means you are keeping up but permanently behind; zero means
 * you are current. It is not an error condition — a batch job that runs hourly is supposed to
 * have lag — but unbounded growth means you will eventually hit the retention window and start
 * losing records you never read.
 *
 * <p>Set the delay with {@code POST /api/consumers/slow/delay?ms=500}, produce a few hundred
 * records, and watch the lag column on the dashboard climb and then drain.
 *
 * <h2>The trap this consumer is one step away from</h2>
 * Processing time per poll must stay under {@code max.poll.interval.ms} (5 minutes here).
 * With {@code max.poll.records = 50}, a delay above ~6000ms means one poll's work exceeds the
 * deadline, the coordinator declares this consumer dead, and the group rebalances — mid-batch,
 * repeatedly, forever, while your code looks perfectly healthy. That is the "rebalance storm",
 * and the fix is almost always to lower {@code max.poll.records}, not to raise the timeout.
 */
@Component
public class SlowConsumer {

    private static final Logger log = LoggerFactory.getLogger(SlowConsumer.class);
    public static final String GROUP = "orders-slow";
    public static final String LISTENER_ID = "slow-orders";

    private final DemoEventBus bus;
    private volatile long delayMs = 1_000L;

    public SlowConsumer(DemoEventBus bus) {
        this.bus = bus;
    }

    @KafkaListener(
            id = LISTENER_ID,
            topics = Topics.ORDERS,
            groupId = GROUP,
            containerFactory = "kafkaListenerContainerFactory",
            autoStartup = "false")
    public void onMessage(ConsumerRecord<String, String> record, Acknowledgment ack) throws InterruptedException {
        Thread.sleep(delayMs);
        log.info("[{}] p{}@{} key={} (took {}ms on purpose)",
                GROUP, record.partition(), record.offset(), record.key(), delayMs);
        bus.publish(DemoEvent.consumed(LISTENER_ID, record.topic(), record.partition(),
                record.offset(), record.key(), GROUP, "processed slowly (" + delayMs + "ms)"));
        ack.acknowledge();
    }

    public void setDelayMs(long delayMs) {
        this.delayMs = Math.max(0, delayMs);
    }

    public long getDelayMs() {
        return delayMs;
    }
}
