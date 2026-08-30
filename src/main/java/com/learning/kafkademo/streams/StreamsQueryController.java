package com.learning.kafkademo.streams;

import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * <b>Interactive queries</b>: reading a Kafka Streams state store directly over HTTP.
 *
 * <p>This is one of the more surprising things Streams can do. The running totals are not in a
 * database — they are in a local RocksDB store inside this JVM, kept correct by the topology
 * and made durable by a changelog topic. You can query it synchronously, which means a Streams
 * app can serve its own aggregates without any external store at all.
 *
 * <p>The caveat in a scaled-out deployment: each instance only holds the partitions it was
 * assigned, so a query might land on the wrong instance. Streams gives you
 * {@code KafkaStreams.queryMetadataForKey(...)} to find out which host owns a key so you can
 * forward the request. With one instance, as here, everything is local.
 *
 * <pre>
 *   GET /api/streams/counts        every word and its running count
 *   GET /api/streams/state         RUNNING / REBALANCING / ERROR
 * </pre>
 */
@RestController
@RequestMapping("/api/streams")
@ConditionalOnProperty(name = "demo.streams.enabled", havingValue = "true")
public class StreamsQueryController {

    private final StreamsBuilderFactoryBean factoryBean;

    public StreamsQueryController(StreamsBuilderFactoryBean factoryBean) {
        this.factoryBean = factoryBean;
    }

    @GetMapping("/state")
    public Map<String, Object> state() {
        KafkaStreams streams = factoryBean.getKafkaStreams();
        return Map.of(
                "state", streams == null ? "NOT_STARTED" : streams.state().toString(),
                "note", "queries only work in the RUNNING state; during REBALANCING the store "
                        + "is being handed over or rebuilt from its changelog topic");
    }

    @GetMapping("/counts")
    public Map<String, Long> counts() {
        KafkaStreams streams = factoryBean.getKafkaStreams();
        if (streams == null || !streams.state().isRunningOrRebalancing()) {
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE,
                    "Kafka Streams is not running — start the app with --demo.streams.enabled=true");
        }
        ReadOnlyKeyValueStore<String, Long> store = streams.store(
                StoreQueryParameters.fromNameAndType(
                        WordCountTopology.STORE_NAME, QueryableStoreTypes.keyValueStore()));

        Map<String, Long> out = new LinkedHashMap<>();
        try (KeyValueIterator<String, Long> it = store.all()) {
            while (it.hasNext()) {
                var entry = it.next();
                out.put(entry.key, entry.value);
            }
        }
        return out;
    }
}
