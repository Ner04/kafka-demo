package com.learning.kafkademo.consumer;

import com.learning.kafkademo.config.Topics;
import com.learning.kafkademo.util.DemoEvent;
import com.learning.kafkademo.util.DemoEventBus;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.TopicSuffixingStrategy;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * Failure handling: retries that don't block the partition, and a dead-letter topic.
 *
 * <h2>The problem with retrying in place</h2>
 * A Kafka partition is a strictly ordered log read by exactly one consumer in the group. If you
 * sit in a {@code catch} block sleeping and retrying record 100, records 101, 102, 103… are not
 * being processed either. One poison record stalls the entire partition, and if you retry long
 * enough you blow {@code max.poll.interval.ms} and get evicted from the group. This is
 * <b>head-of-line blocking</b>, and it is why Kafka has no built-in "retry later".
 *
 * <h2>What {@code @RetryableTopic} does instead</h2>
 * Spring creates a chain of real topics and moves the failing record forward through them:
 *
 * <pre>
 *   unreliable-orders            attempt 1 — fails
 *      -> unreliable-orders-retry-0   attempt 2, after ~2s
 *      -> unreliable-orders-retry-1   attempt 3, after ~4s
 *      -> unreliable-orders-retry-2   attempt 4, after ~8s
 *      -> unreliable-orders-dlt       give up; a human looks at it
 * </pre>
 *
 * The main partition is never blocked: the record is <i>moved</i>, not held. The delay is
 * achieved by pausing the retry topic's consumer, not by sleeping in your listener.
 *
 * <p>The cost is honest and worth stating: <b>ordering is lost for retried records</b>. Record
 * 100 comes back after 101 has already been processed. If you need strict ordering per key,
 * retry topics are the wrong tool and you must block (and accept the stall) instead.
 *
 * <p>Every record that fails once carries its history in headers on the DLT — original topic,
 * partition, offset, timestamp, exception class and stack trace. See {@link #handleDlt}.
 */
@Component
public class UnreliableOrderConsumer {

    private static final Logger log = LoggerFactory.getLogger(UnreliableOrderConsumer.class);
    public static final String GROUP = "orders-unreliable";
    public static final String LISTENER_ID = "unreliable-orders";

    private final DemoEventBus bus;

    /** Every Nth record fails; flip this from the REST API to change the failure rate. */
    private final AtomicInteger seen = new AtomicInteger();
    private volatile int failEvery = 2;
    private volatile boolean failAlways = false;

    public UnreliableOrderConsumer(DemoEventBus bus) {
        this.bus = bus;
    }

    @RetryableTopic(
            attempts = "4",
            backoff = @Backoff(delay = 2_000L, multiplier = 2.0, maxDelay = 10_000L),
            topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_INDEX_VALUE,
            dltTopicSuffix = "-dlt",
            kafkaTemplate = "kafkaTemplate",
            // The retry and DLT topics get their own listener containers. Point them at the
            // same RECORD-ack factory, or they inherit the manual-ack default and never commit.
            listenerContainerFactory = "retryListenerFactory",
            // Deserialization failures can never succeed on a retry, so skip straight to the DLT.
            exclude = {
                    org.springframework.kafka.support.serializer.DeserializationException.class,
                    org.springframework.messaging.converter.MessageConversionException.class
            })
    @KafkaListener(
            id = LISTENER_ID,
            topics = Topics.UNRELIABLE,
            groupId = GROUP,
            containerFactory = "retryListenerFactory")
    public void onMessage(ConsumerRecord<String, String> record,
                          @Header(KafkaHeaders.RECEIVED_TOPIC) String receivedTopic) {

        boolean isRetry = !receivedTopic.equals(Topics.UNRELIABLE);
        int n = seen.incrementAndGet();
        boolean shouldFail = failAlways || (failEvery > 0 && n % failEvery == 0);

        log.info("[{}] received from {} p{}@{} key={} (attempt #{}{})",
                GROUP, receivedTopic, record.partition(), record.offset(), record.key(), n,
                isRetry ? ", THIS IS A RETRY TOPIC" : "");

        if (shouldFail) {
            bus.publish(DemoEvent.error(LISTENER_ID, receivedTopic, record.partition(),
                    record.offset(), record.key(),
                    "processing FAILED — will be forwarded to the next retry topic"));
            throw new IllegalStateException(
                    "simulated downstream failure for key=" + record.key()
                            + " (from " + receivedTopic + ")");
        }

        bus.publish(DemoEvent.consumed(LISTENER_ID, receivedTopic, record.partition(),
                record.offset(), record.key(), GROUP,
                isRetry ? "succeeded on a RETRY topic" : "succeeded first time"));
    }

    /**
     * The end of the line. Called once per record that exhausted every attempt.
     *
     * <p>In production this is where you alert, or persist the record for manual replay. The
     * important property is that the record is <b>still in Kafka</b>, on a durable topic, with
     * full context in its headers — nothing has been lost, it has just been set aside.
     */
    @DltHandler
    public void handleDlt(ConsumerRecord<String, String> record,
                          @Header(name = KafkaHeaders.DLT_ORIGINAL_TOPIC, required = false) byte[] originalTopic,
                          @Header(name = KafkaHeaders.DLT_EXCEPTION_MESSAGE, required = false) String exceptionMessage) {

        String original = originalTopic == null
                ? "(unknown)"
                : new String(originalTopic, java.nio.charset.StandardCharsets.UTF_8);
        log.error("[DLT] giving up on key={} (originally from {}): {}",
                record.key(), original, exceptionMessage);

        bus.publish(DemoEvent.error("dlt-handler", record.topic(), record.partition(),
                record.offset(), record.key(),
                "DEAD LETTER after 4 attempts (original topic " + original + "): " + exceptionMessage));
    }

    // ---------------------------------------------------------------- knobs for the labs

    public void setFailEvery(int failEvery) {
        this.failEvery = failEvery;
        this.failAlways = false;
    }

    public void setFailAlways(boolean failAlways) {
        this.failAlways = failAlways;
    }

    public String describe() {
        return failAlways
                ? "every record fails (all of them will reach the DLT)"
                : "every " + failEvery + (failEvery == 2 ? "nd" : "th") + " record fails";
    }
}
