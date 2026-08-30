package com.learning.kafkademo.consumer;

import com.learning.kafkademo.config.Topics;
import com.learning.kafkademo.model.OrderEvent;
import com.learning.kafkademo.util.DemoEvent;
import com.learning.kafkademo.util.DemoEventBus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

/**
 * The same records, deserialized straight into an {@link OrderEvent}.
 *
 * <p>Instead of the raw {@code ConsumerRecord}, Spring can inject the pieces you actually want
 * via {@code @Payload} and {@code @Header}. The {@link KafkaHeaders} constants map onto the
 * record's metadata, not onto user headers:
 *
 * <pre>
 *   KafkaHeaders.RECEIVED_TOPIC       the topic it came from
 *   KafkaHeaders.RECEIVED_PARTITION   which partition
 *   KafkaHeaders.OFFSET               position within that partition
 *   KafkaHeaders.RECEIVED_KEY         the message key
 *   KafkaHeaders.RECEIVED_TIMESTAMP   broker or producer timestamp
 *   KafkaHeaders.GROUP_ID             the consumer group doing the reading
 * </pre>
 *
 * <p>This is the same data as {@link BasicOrderConsumer} sees — a different <b>group</b>, so it
 * gets its own independent copy of every record and its own offsets. Two groups reading one
 * topic never interfere with each other, and neither one "uses up" the messages.
 */
@Component
public class TypedOrderConsumer {

    private static final Logger log = LoggerFactory.getLogger(TypedOrderConsumer.class);
    public static final String GROUP = "orders-typed";

    private final DemoEventBus bus;

    public TypedOrderConsumer(DemoEventBus bus) {
        this.bus = bus;
    }

    @KafkaListener(
            id = "typed-orders",
            topics = Topics.ORDERS,
            groupId = GROUP,
            containerFactory = "typedOrderListenerFactory")
    public void onOrder(@Payload OrderEvent order,
                        @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
                        @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                        @Header(KafkaHeaders.OFFSET) long offset,
                        @Header(name = KafkaHeaders.RECEIVED_KEY, required = false) String key,
                        Acknowledgment ack) {

        log.info("[{}] p{}@{} key={} -> order {} x{} {} from {}",
                GROUP, partition, offset, key,
                order.orderId(), order.quantity(), order.amount(), order.region());

        bus.publish(DemoEvent.consumed("typed-orders", topic, partition, offset, key, GROUP,
                "deserialized OrderEvent " + order.orderId() + " (" + order.item() + " x" + order.quantity() + ")"));

        ack.acknowledge();
    }
}
