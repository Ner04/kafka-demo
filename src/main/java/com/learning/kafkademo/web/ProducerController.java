package com.learning.kafkademo.web;

import com.learning.kafkademo.config.Topics;
import com.learning.kafkademo.model.OrderEvent;
import com.learning.kafkademo.producer.OrderProducer;
import com.learning.kafkademo.producer.SendReport;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * One endpoint per producer behaviour. Each returns the partition and offset the broker chose,
 * so you can see cause and effect immediately.
 *
 * <pre>
 *   POST /api/produce/sync                         acks=all, blocking
 *   POST /api/produce/async?count=20               the normal, batched way
 *   POST /api/produce/fire-and-forget?count=100    acks=0
 *   POST /api/produce/keyed?key=EU&count=5         same key -> same partition -> ordered
 *   POST /api/produce/unkeyed?count=5              null key -> sticky partitioner
 *   POST /api/produce/to-partition?partition=2     bypass the partitioner entirely
 *   POST /api/produce/custom-partitioner           RegionPartitioner: EU always -> p0
 *   POST /api/produce/with-headers?traceId=abc     record headers
 *   POST /api/produce/transactional?fail=false     two topics, atomically
 *   POST /api/produce/unreliable?count=6           feeds the retry/DLT listener
 *   POST /api/produce/single-partition             total ordering topic
 *   POST /api/produce/short-retention              a record that expires in 60s
 *   POST /api/produce/profile?userId=u1&value=x    upsert on the compacted topic
 *   POST /api/produce/profile/delete?userId=u1     tombstone
 *   POST /api/produce/streams-input?text=...       feeds the Kafka Streams topology
 * </pre>
 */
@RestController
@RequestMapping("/api/produce")
public class ProducerController {

    private final OrderProducer producer;

    public ProducerController(OrderProducer producer) {
        this.producer = producer;
    }

    @PostMapping("/sync")
    public SendReport sync(@RequestBody(required = false) OrderEvent order) {
        return producer.sendSync(order != null ? order : producer.randomOrder());
    }

    @PostMapping("/async")
    public Map<String, String> async(@RequestParam(defaultValue = "20") int count) {
        return Map.of("result", producer.sendAsync(clamp(count)));
    }

    @PostMapping("/fire-and-forget")
    public Map<String, String> fireAndForget(@RequestParam(defaultValue = "100") int count) {
        return Map.of("result", producer.fireAndForget(clamp(count)));
    }

    @PostMapping("/keyed")
    public List<SendReport> keyed(@RequestParam(defaultValue = "EU") String key,
                                  @RequestParam(defaultValue = "5") int count) {
        return producer.sendKeyed(key, clamp(count));
    }

    @PostMapping("/unkeyed")
    public List<SendReport> unkeyed(@RequestParam(defaultValue = "5") int count) {
        return producer.sendUnkeyed(clamp(count));
    }

    @PostMapping("/to-partition")
    public SendReport toPartition(@RequestParam int partition) {
        return producer.sendToPartition(partition, producer.randomOrder());
    }

    @PostMapping("/custom-partitioner")
    public List<SendReport> customPartitioner(
            @RequestParam(defaultValue = "EU,US,APAC,EU,LATAM,EU") String regions) {
        return producer.sendWithCustomPartitioner(Arrays.asList(regions.split(",")));
    }

    @PostMapping("/with-headers")
    public SendReport withHeaders(@RequestParam(required = false) String traceId) {
        String id = traceId != null ? traceId : UUID.randomUUID().toString();
        return producer.sendWithHeaders(producer.randomOrder(), id);
    }

    @PostMapping("/transactional")
    public Map<String, String> transactional(@RequestParam(defaultValue = "false") boolean fail) {
        return Map.of("result", producer.sendTransactional(producer.randomOrder(), fail));
    }

    @PostMapping("/unreliable")
    public List<SendReport> unreliable(@RequestParam(defaultValue = "6") int count) {
        return java.util.stream.IntStream.range(0, clamp(count))
                .mapToObj(i -> producer.sendUnreliable(producer.randomOrder()))
                .toList();
    }

    @PostMapping("/single-partition")
    public List<SendReport> singlePartition(@RequestParam(defaultValue = "5") int count) {
        return java.util.stream.IntStream.range(0, clamp(count))
                .mapToObj(i -> producer.sendToSinglePartitionTopic(producer.randomOrder()))
                .toList();
    }

    @PostMapping("/short-retention")
    public SendReport shortRetention(@RequestParam(defaultValue = "this will vanish") String text) {
        return producer.sendShortRetention(text);
    }

    @PostMapping("/profile")
    public SendReport upsertProfile(@RequestParam String userId,
                                    @RequestParam(defaultValue = "v1") String value) {
        return producer.upsertProfile(userId, value);
    }

    @PostMapping("/profile/delete")
    public SendReport deleteProfile(@RequestParam String userId) {
        return producer.deleteProfile(userId);
    }

    @PostMapping("/streams-input")
    public SendReport streamsInput(
            @RequestParam(defaultValue = "kafka streams counts words kafka kafka") String text) {
        return producer.sendText(Topics.STREAMS_INPUT, "line", text);
    }

    /** A convenience for the dashboard: build an order from query params. */
    @PostMapping("/order")
    public SendReport order(@RequestParam(defaultValue = "EU") String region,
                            @RequestParam(defaultValue = "widget") String item,
                            @RequestParam(defaultValue = "1") int quantity) {
        OrderEvent order = OrderEvent.of(
                "ORD-" + UUID.randomUUID().toString().substring(0, 8),
                "CUST-" + region, region, item, quantity,
                BigDecimal.valueOf(quantity * 19.99).setScale(2, java.math.RoundingMode.HALF_UP));
        return producer.sendSync(order);
    }

    private static int clamp(int count) {
        return Math.max(1, Math.min(count, 5_000));
    }
}
