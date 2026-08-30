package com.learning.kafkademo.web;

import com.learning.kafkademo.consumer.SeekableConsumer;
import com.learning.kafkademo.consumer.SlowConsumer;
import com.learning.kafkademo.consumer.UnreliableOrderConsumer;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.http.HttpStatus;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Start and stop consumers at runtime — the most useful lever in the whole project.
 *
 * <p>Spring keeps every {@code @KafkaListener} in a {@link KafkaListenerEndpointRegistry}, keyed
 * by the {@code id} on the annotation. Starting a container makes its consumer join the group;
 * stopping it makes the consumer leave. Both trigger a <b>rebalance</b>, which means you can sit
 * on the dashboard, click start, and watch partitions move between consumers in real time.
 *
 * <pre>
 *   GET  /api/consumers                       every listener, its group, and what it owns
 *   POST /api/consumers/{id}/start
 *   POST /api/consumers/{id}/stop
 *   POST /api/consumers/{id}/pause            keep group membership, stop fetching
 *   POST /api/consumers/{id}/resume
 *   POST /api/consumers/slow/delay?ms=500     make the lag lab's consumer slower
 *   POST /api/consumers/unreliable/fail-every?n=2
 *   POST /api/consumers/seek/beginning        replay from offset 0
 *   POST /api/consumers/seek/end              skip the backlog
 *   POST /api/consumers/seek/offset?partition=0&offset=10
 *   POST /api/consumers/seek/timestamp?minutesAgo=5
 * </pre>
 *
 * <p>Pause is worth knowing about separately from stop. A <b>paused</b> container keeps its
 * group membership and keeps heartbeating — it simply stops fetching records. No rebalance
 * happens, and nobody else takes over its partitions. That is what you want for back-pressure
 * ("my database is down, hold on"), whereas stop is what you want for shutdown.
 */
@RestController
@RequestMapping("/api/consumers")
public class ConsumerControlController {

    private final KafkaListenerEndpointRegistry registry;
    private final SlowConsumer slowConsumer;
    private final UnreliableOrderConsumer unreliableConsumer;
    private final SeekableConsumer seekableConsumer;

    public ConsumerControlController(KafkaListenerEndpointRegistry registry,
                                     SlowConsumer slowConsumer,
                                     UnreliableOrderConsumer unreliableConsumer,
                                     SeekableConsumer seekableConsumer) {
        this.registry = registry;
        this.slowConsumer = slowConsumer;
        this.unreliableConsumer = unreliableConsumer;
        this.seekableConsumer = seekableConsumer;
    }

    @GetMapping
    public List<Map<String, Object>> list() {
        List<Map<String, Object>> out = new ArrayList<>();
        for (String id : registry.getListenerContainerIds()) {
            MessageListenerContainer container = registry.getListenerContainer(id);
            if (container == null) {
                continue;
            }
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("id", id);
            row.put("groupId", container.getGroupId());
            row.put("running", container.isRunning());
            row.put("paused", container.isContainerPaused());
            row.put("concurrency", concurrencyOf(container));
            var assigned = container.getAssignedPartitions();
            row.put("assignedPartitions", assigned == null
                    ? List.of()
                    : assigned.stream().map(tp -> tp.topic() + "-" + tp.partition()).sorted().toList());
            out.add(row);
        }
        out.sort(Comparator.comparing(m -> String.valueOf(m.get("id"))));
        return out;
    }

    @PostMapping("/{id}/start")
    public Map<String, Object> start(@PathVariable String id) {
        MessageListenerContainer container = require(id);
        container.start();
        return status(id, container, "started — this consumer is joining the group, expect a rebalance");
    }

    @PostMapping("/{id}/stop")
    public Map<String, Object> stop(@PathVariable String id) {
        MessageListenerContainer container = require(id);
        container.stop();
        return status(id, container, "stopped — it left the group, its partitions are being reassigned");
    }

    @PostMapping("/{id}/pause")
    public Map<String, Object> pause(@PathVariable String id) {
        MessageListenerContainer container = require(id);
        container.pause();
        return status(id, container,
                "paused — still a group member, still heartbeating, but no longer fetching. No rebalance.");
    }

    @PostMapping("/{id}/resume")
    public Map<String, Object> resume(@PathVariable String id) {
        MessageListenerContainer container = require(id);
        container.resume();
        return status(id, container, "resumed — fetching again from exactly where it left off");
    }

    // ---------------------------------------------------------------- lab knobs

    @PostMapping("/slow/delay")
    public Map<String, Object> slowDelay(@RequestParam long ms) {
        slowConsumer.setDelayMs(ms);
        return Map.of("delayMs", slowConsumer.getDelayMs(),
                "note", "with max.poll.records=50, anything above ~6000ms will blow "
                        + "max.poll.interval.ms and cause a rebalance storm");
    }

    @PostMapping("/unreliable/fail-every")
    public Map<String, Object> failEvery(@RequestParam(defaultValue = "2") int n,
                                         @RequestParam(defaultValue = "false") boolean always) {
        if (always) {
            unreliableConsumer.setFailAlways(true);
        } else {
            unreliableConsumer.setFailEvery(n);
        }
        return Map.of("behaviour", unreliableConsumer.describe());
    }

    // ---------------------------------------------------------------- seeking

    @PostMapping("/seek/beginning")
    public Map<String, Object> seekBeginning() {
        return Map.of("result", seekableConsumer.seekToBeginning(),
                "assigned", seekableConsumer.assignedPartitions().toString());
    }

    @PostMapping("/seek/end")
    public Map<String, Object> seekEnd() {
        return Map.of("result", seekableConsumer.seekToEnd());
    }

    @PostMapping("/seek/offset")
    public Map<String, Object> seekOffset(@RequestParam int partition, @RequestParam long offset) {
        return Map.of("result", seekableConsumer.seekTo(partition, offset));
    }

    @PostMapping("/seek/timestamp")
    public Map<String, Object> seekTimestamp(@RequestParam(defaultValue = "5") long minutesAgo) {
        long millis = Instant.now().minusSeconds(minutesAgo * 60).toEpochMilli();
        return Map.of("result", seekableConsumer.seekToTimestamp(millis));
    }

    // ---------------------------------------------------------------- helpers

    private MessageListenerContainer require(String id) {
        MessageListenerContainer container = registry.getListenerContainer(id);
        if (container == null) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND,
                    "no listener with id '" + id + "'. Try GET /api/consumers");
        }
        return container;
    }

    private static Map<String, Object> status(String id, MessageListenerContainer container, String note) {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("id", id);
        out.put("groupId", container.getGroupId());
        out.put("running", container.isRunning());
        out.put("paused", container.isContainerPaused());
        out.put("note", note);
        return out;
    }

    private static Object concurrencyOf(MessageListenerContainer container) {
        if (container instanceof org.springframework.kafka.listener.ConcurrentMessageListenerContainer<?, ?> c) {
            return c.getConcurrency();
        }
        return 1;
    }
}
