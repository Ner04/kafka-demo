package com.learning.kafkademo.producer;

import com.learning.kafkademo.config.Topics;
import com.learning.kafkademo.model.OrderEvent;
import com.learning.kafkademo.model.PaymentEvent;
import com.learning.kafkademo.util.DemoEvent;
import com.learning.kafkademo.util.DemoEventBus;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Every way there is to put a record into Kafka, one method each.
 *
 * <p>Drive them from the dashboard or with curl — see {@code web/ProducerDemoController}.
 * Each method returns the {@link SendReport} so you can watch the partition and offset the
 * broker chose.
 */
@Service
public class OrderProducer {

    private static final Logger log = LoggerFactory.getLogger(OrderProducer.class);

    private final KafkaTemplate<String, Object> safeTemplate;
    private final KafkaTemplate<String, Object> fireAndForgetTemplate;
    private final KafkaTemplate<String, Object> leaderAckTemplate;
    private final KafkaTemplate<String, Object> customPartitionerTemplate;
    private final KafkaTemplate<String, Object> transactionalTemplate;
    private final DemoEventBus bus;

    public OrderProducer(KafkaTemplate<String, Object> kafkaTemplate,
                         @Qualifier("fireAndForgetTemplate") KafkaTemplate<String, Object> fireAndForgetTemplate,
                         @Qualifier("leaderAckTemplate") KafkaTemplate<String, Object> leaderAckTemplate,
                         @Qualifier("customPartitionerTemplate") KafkaTemplate<String, Object> customPartitionerTemplate,
                         @Qualifier("transactionalKafkaTemplate") KafkaTemplate<String, Object> transactionalTemplate,
                         DemoEventBus bus) {
        this.safeTemplate = kafkaTemplate;
        this.fireAndForgetTemplate = fireAndForgetTemplate;
        this.leaderAckTemplate = leaderAckTemplate;
        this.customPartitionerTemplate = customPartitionerTemplate;
        this.transactionalTemplate = transactionalTemplate;
        this.bus = bus;
    }

    // =======================================================================
    //  1. FIRE AND FORGET  (acks=0)
    // =======================================================================

    /**
     * Hand the record to the producer's buffer and walk away. We never look at the future, so
     * a serialization error, a dead broker or a full buffer all pass silently.
     *
     * <p>Legitimate for metrics and clickstream where losing 0.01% is cheaper than the latency
     * of waiting. Never for money.
     *
     * <p>Notice this returns no partition or offset: there is nothing to report yet, because
     * the record has not left the JVM.
     */
    public String fireAndForget(int count) {
        for (int i = 0; i < count; i++) {
            OrderEvent order = randomOrder();
            fireAndForgetTemplate.send(Topics.ORDERS, order.region(), order);
        }
        bus.publish(DemoEvent.info("fireAndForget",
                "queued " + count + " records with acks=0 — no ack, no retry, no idea if they landed"));
        return "queued " + count + " records with acks=0 (no delivery guarantee)";
    }

    // =======================================================================
    //  2. SYNCHRONOUS SEND  (block on the future)
    // =======================================================================

    /**
     * Block until the broker acknowledges. This turns Kafka's async pipeline into a
     * request/response call: correct, easy to reason about, and roughly 100x slower, because
     * batching can never kick in — every record is its own round trip.
     *
     * <p>Use it when you genuinely cannot proceed without knowing the record is durable
     * (and then consider whether you should be batching at a higher level instead).
     */
    public SendReport sendSync(OrderEvent order) {
        long start = System.nanoTime();
        try {
            SendResult<String, Object> result =
                    safeTemplate.send(Topics.ORDERS, order.region(), order).get(15, TimeUnit.SECONDS);
            long ms = (System.nanoTime() - start) / 1_000_000;
            SendReport report = SendReport.from(result, ms, "acks=all, blocked until the ISR had it");
            publish(report, order.orderId());
            return report;
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while waiting for the broker ack", ex);
        } catch (ExecutionException | TimeoutException ex) {
            bus.publish(DemoEvent.error("sendSync", Topics.ORDERS, null, null, order.region(),
                    "send failed: " + ex.getMessage()));
            throw new IllegalStateException("send failed", ex);
        }
    }

    // =======================================================================
    //  3. ASYNCHRONOUS SEND WITH A CALLBACK  (the normal way)
    // =======================================================================

    /**
     * The idiomatic pattern: send, attach a callback, keep going. Throughput comes from the
     * fact that many records pile into one batch while you are not waiting.
     *
     * <p>The callback runs on the producer's <b>I/O thread</b>. Do not block in it — no database
     * calls, no synchronous HTTP — or you stall every other send in the producer.
     */
    public String sendAsync(int count) {
        List<CompletableFuture<SendResult<String, Object>>> futures = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            OrderEvent order = randomOrder();
            CompletableFuture<SendResult<String, Object>> future =
                    safeTemplate.send(Topics.ORDERS, order.region(), order);
            future.whenComplete((result, ex) -> {
                if (ex != null) {
                    log.error("send failed for {}", order.orderId(), ex);
                    bus.publish(DemoEvent.error("sendAsync", Topics.ORDERS, null, null,
                            order.region(), ex.getMessage()));
                } else {
                    var md = result.getRecordMetadata();
                    bus.publish(DemoEvent.produced("sendAsync", md.topic(), md.partition(),
                            md.offset(), order.region(),
                            order.orderId() + " (" + order.region() + ")"));
                }
            });
            futures.add(future);
        }
        return "fired " + count + " async sends; watch the live feed for the partitions the broker chose";
    }

    // =======================================================================
    //  4. KEYS AND PARTITIONS
    // =======================================================================

    /**
     * The single most important producer behaviour: <b>same key -&gt; same partition -&gt;
     * guaranteed order</b>.
     *
     * <p>Send several records with the same key and every one lands on the same partition and
     * therefore is read in the order you wrote it. Send with a {@code null} key and they scatter,
     * and all ordering guarantees evaporate.
     *
     * <p>This is why "customer id" or "account id" is almost always the right key: it gives you
     * ordering exactly where ordering matters, while still letting different customers be
     * processed in parallel.
     */
    public List<SendReport> sendKeyed(String key, int count) {
        List<SendReport> reports = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            OrderEvent order = OrderEvent.of("ORD-" + UUID.randomUUID().toString().substring(0, 8),
                    "CUST-" + key, key, "widget", i + 1, BigDecimal.valueOf(10L * (i + 1)));
            reports.add(sendAndReport(safeTemplate, Topics.ORDERS, key, order,
                    "keyed: murmur2(\"" + key + "\") % 3"));
        }
        return reports;
    }

    /** Null key: the sticky partitioner fills one batch, then moves on. Order is not preserved. */
    public List<SendReport> sendUnkeyed(int count) {
        List<SendReport> reports = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            OrderEvent order = randomOrder();
            reports.add(sendAndReport(safeTemplate, Topics.ORDERS, null, order,
                    "null key: sticky partitioner picks the partition"));
        }
        return reports;
    }

    /**
     * Bypass the partitioner entirely and name the partition yourself.
     *
     * <p>Rare, and usually a smell: you have hard-coded a fact ("partition 2") that changes the
     * day someone adds partitions. Legitimate uses are testing, and consumers that own a
     * partition explicitly via {@code assign()} rather than a consumer group.
     */
    public SendReport sendToPartition(int partition, OrderEvent order) {
        long start = System.nanoTime();
        try {
            SendResult<String, Object> result = safeTemplate
                    .send(Topics.ORDERS, partition, order.region(), order)
                    .get(15, TimeUnit.SECONDS);
            long ms = (System.nanoTime() - start) / 1_000_000;
            SendReport report = SendReport.from(result, ms,
                    "explicit partition " + partition + " — partitioner not consulted");
            publish(report, order.orderId());
            return report;
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(ex);
        } catch (ExecutionException | TimeoutException ex) {
            throw new IllegalStateException("send to partition " + partition + " failed", ex);
        }
    }

    /** Routes through {@code RegionPartitioner}: EU always goes to partition 0. */
    public List<SendReport> sendWithCustomPartitioner(List<String> regions) {
        List<SendReport> reports = new ArrayList<>();
        for (String region : regions) {
            OrderEvent order = OrderEvent.of("ORD-" + UUID.randomUUID().toString().substring(0, 8),
                    "CUST-" + region, region, "gadget", 1, BigDecimal.valueOf(99));
            reports.add(sendAndReport(customPartitionerTemplate, Topics.ORDERS, region, order,
                    "RegionPartitioner: EU->p0, everything else hashed over p1..pN"));
        }
        return reports;
    }

    // =======================================================================
    //  5. HEADERS
    // =======================================================================

    /**
     * Headers are arbitrary {@code String -> byte[]} metadata that ride along with the record.
     * They are the right home for tracing ids, schema versions, tenant ids and retry counts —
     * anything a consumer might want to read <b>without deserializing the payload</b>.
     *
     * <p>Spring's retry/DLT machinery uses headers heavily: {@code kafka_dlt-original-topic},
     * {@code kafka_dlt-exception-message} and friends are all just headers.
     */
    public SendReport sendWithHeaders(OrderEvent order, String traceId) {
        ProducerRecord<String, Object> record =
                new ProducerRecord<>(Topics.ORDERS, null, order.region(), order);
        record.headers()
                .add(new RecordHeader("trace-id", traceId.getBytes(StandardCharsets.UTF_8)))
                .add(new RecordHeader("schema-version", "v2".getBytes(StandardCharsets.UTF_8)))
                .add(new RecordHeader("produced-by", "kafka-demo".getBytes(StandardCharsets.UTF_8)));
        long start = System.nanoTime();
        try {
            SendResult<String, Object> result = safeTemplate.send(record).get(15, TimeUnit.SECONDS);
            long ms = (System.nanoTime() - start) / 1_000_000;
            SendReport report = SendReport.from(result, ms, "3 headers attached (trace-id=" + traceId + ")");
            publish(report, order.orderId());
            return report;
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(ex);
        } catch (ExecutionException | TimeoutException ex) {
            throw new IllegalStateException("send with headers failed", ex);
        }
    }

    // =======================================================================
    //  6. COMPACTION AND TOMBSTONES
    // =======================================================================

    /** Write the current value for a key on the compacted topic. */
    public SendReport upsertProfile(String userId, String payload) {
        return sendAndReport(safeTemplate, Topics.COMPACTED_PROFILES, userId,
                new java.util.LinkedHashMap<>(java.util.Map.of("userId", userId, "profile", payload)),
                "upsert on a compacted topic — the log cleaner will eventually drop older values for this key");
    }

    /**
     * A <b>tombstone</b>: a record with a {@code null} value. On a compacted topic this is how
     * you delete a key. The tombstone itself is retained for {@code delete.retention.ms} so
     * that consumers which are behind still see the deletion, then it is removed too.
     */
    public SendReport deleteProfile(String userId) {
        return sendAndReport(safeTemplate, Topics.COMPACTED_PROFILES, userId, null,
                "TOMBSTONE (null value) — deletes this key from the compacted log");
    }

    // =======================================================================
    //  7. TRANSACTIONS  (the write side of exactly-once)
    // =======================================================================

    /**
     * Write to two topics atomically.
     *
     * <p>Everything inside the callback either becomes visible together or not at all — to
     * consumers configured with {@code isolation.level=read_committed}. A {@code read_uncommitted}
     * consumer (the default!) sees aborted records as if they were normal. That surprise is the
     * single most common exactly-once bug.
     *
     * <p>Pass {@code failHalfway=true} to throw after the first send: the transaction aborts,
     * and neither record ever becomes visible to a read_committed consumer, even though both
     * were physically appended to their logs.
     */
    public String sendTransactional(OrderEvent order, boolean failHalfway) {
        try {
            transactionalTemplate.executeInTransaction(operations -> {
                operations.send(Topics.ORDERS, order.region(), order);
                if (failHalfway) {
                    throw new IllegalStateException(
                            "deliberate failure after the first send — watch the transaction abort");
                }
                PaymentEvent payment = PaymentEvent.of(
                        "PAY-" + UUID.randomUUID().toString().substring(0, 8),
                        order.orderId(), order.amount(), "CAPTURED");
                operations.send(Topics.PAYMENTS, order.orderId(), payment);
                return true;
            });
            bus.publish(DemoEvent.info("transaction",
                    "COMMITTED: order + payment are visible together to read_committed consumers"));
            return "transaction committed: order -> " + Topics.ORDERS + ", payment -> " + Topics.PAYMENTS;
        } catch (RuntimeException ex) {
            bus.publish(DemoEvent.info("transaction",
                    "ABORTED: " + ex.getMessage()
                            + " — the records are on disk but invisible to read_committed consumers"));
            return "transaction aborted: " + ex.getMessage();
        }
    }

    // =======================================================================
    //  Helpers
    // =======================================================================

    /** Used by the retry/DLT lab: this topic has a listener that fails on purpose. */
    public SendReport sendUnreliable(OrderEvent order) {
        return sendAndReport(safeTemplate, Topics.UNRELIABLE, order.region(), order,
                "headed for a listener that throws — watch the retry topics fill up");
    }

    public SendReport sendToSinglePartitionTopic(OrderEvent order) {
        return sendAndReport(safeTemplate, Topics.SINGLE_PARTITION, order.region(), order,
                "1-partition topic: total ordering, one useful consumer per group");
    }

    public SendReport sendShortRetention(String text) {
        return sendAndReport(safeTemplate, Topics.SHORT_RETENTION, "k", text,
                "retention.ms=60000 — this record is deleted about a minute from now");
    }

    public SendReport sendText(String topic, String key, String text) {
        return sendAndReport(safeTemplate, topic, key, text, "plain text record");
    }

    private SendReport sendAndReport(KafkaTemplate<String, Object> template, String topic,
                                     String key, Object value, String note) {
        long start = System.nanoTime();
        try {
            SendResult<String, Object> result = template.send(topic, key, value).get(15, TimeUnit.SECONDS);
            long ms = (System.nanoTime() - start) / 1_000_000;
            SendReport report = SendReport.from(result, ms, note);
            publish(report, note);
            return report;
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(ex);
        } catch (ExecutionException | TimeoutException ex) {
            bus.publish(DemoEvent.error("producer", topic, null, null, key, ex.getMessage()));
            throw new IllegalStateException("send to " + topic + " failed: " + ex.getMessage(), ex);
        }
    }

    private void publish(SendReport report, String detail) {
        bus.publish(DemoEvent.produced("producer", report.topic(), report.partition(),
                report.offset(), report.key(), detail));
    }

    private static final String[] REGIONS = {"EU", "US", "APAC", "LATAM"};
    private static final String[] ITEMS = {"keyboard", "monitor", "cable", "dock", "mouse"};

    public OrderEvent randomOrder() {
        int i = java.util.concurrent.ThreadLocalRandom.current().nextInt(REGIONS.length);
        int j = java.util.concurrent.ThreadLocalRandom.current().nextInt(ITEMS.length);
        int qty = 1 + java.util.concurrent.ThreadLocalRandom.current().nextInt(5);
        return OrderEvent.of(
                "ORD-" + UUID.randomUUID().toString().substring(0, 8),
                "CUST-" + java.util.concurrent.ThreadLocalRandom.current().nextInt(1000),
                REGIONS[i],
                ITEMS[j],
                qty,
                BigDecimal.valueOf(qty * 19.99).setScale(2, java.math.RoundingMode.HALF_UP));
    }
}
