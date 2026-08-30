package com.learning.kafkademo.web;

import com.learning.kafkademo.util.DemoEvent;
import com.learning.kafkademo.util.DemoEventBus;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.util.List;
import java.util.Map;

/** The dashboard's live feed: every produce, consume, rebalance and failure, as it happens. */
@RestController
@RequestMapping("/api/events")
public class LiveFeedController {

    private final DemoEventBus bus;

    public LiveFeedController(DemoEventBus bus) {
        this.bus = bus;
    }

    @GetMapping(path = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter stream() {
        return bus.subscribe();
    }

    @GetMapping("/recent")
    public List<DemoEvent> recent() {
        return bus.recent();
    }

    @DeleteMapping
    public Map<String, String> clear() {
        bus.clear();
        return Map.of("result", "cleared");
    }
}
