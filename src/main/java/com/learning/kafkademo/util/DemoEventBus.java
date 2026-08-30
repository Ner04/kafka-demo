package com.learning.kafkademo.util;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * An in-memory fan-out of {@link DemoEvent}s to the browser via Server-Sent Events.
 *
 * <p>This is plumbing for the dashboard, not a Kafka concept — but it is worth noticing the
 * shape: a bounded in-memory ring buffer with N live subscribers is roughly "Kafka, if Kafka
 * were a single process with no disk, no replication and no offsets". Everything Kafka adds on
 * top of this is what makes it survive a restart, a crash, or a slow consumer.
 */
@Component
public class DemoEventBus {

    private static final Logger log = LoggerFactory.getLogger(DemoEventBus.class);
    private static final int HISTORY_LIMIT = 300;

    private final List<SseEmitter> emitters = new CopyOnWriteArrayList<>();
    private final Deque<DemoEvent> history = new ConcurrentLinkedDeque<>();

    public void publish(DemoEvent event) {
        history.addLast(event);
        while (history.size() > HISTORY_LIMIT) {
            history.pollFirst();
        }
        for (SseEmitter emitter : emitters) {
            try {
                emitter.send(SseEmitter.event().name("demo").data(event));
            } catch (IOException | IllegalStateException ex) {
                emitters.remove(emitter);
            }
        }
    }

    public SseEmitter subscribe() {
        SseEmitter emitter = new SseEmitter(0L); // 0 = never time out
        emitters.add(emitter);
        emitter.onCompletion(() -> emitters.remove(emitter));
        emitter.onTimeout(() -> emitters.remove(emitter));
        emitter.onError(e -> emitters.remove(emitter));
        try {
            emitter.send(SseEmitter.event().name("demo")
                    .data(DemoEvent.info("dashboard", "connected to live event stream")));
        } catch (IOException ex) {
            log.debug("subscriber went away immediately", ex);
        }
        return emitter;
    }

    /** Newest first, for the dashboard's initial paint. */
    public List<DemoEvent> recent() {
        List<DemoEvent> copy = new ArrayList<>(history);
        java.util.Collections.reverse(copy);
        return copy;
    }

    public void clear() {
        history.clear();
    }
}
