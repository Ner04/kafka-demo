# 09 — Kafka Streams

Code: `streams/WordCountTopology.java`, `streams/StreamsQueryController.java`
Off by default. Start with `./run.sh --streams`.

## It is a library, not a cluster

There is no Streams server to deploy. `kafka-streams` is a JAR: your application *is* the
runtime. Underneath it is a consumer, a producer and a local RocksDB store, wired together by a
topology.

Scaling out means starting more copies of your app. They form one consumer group and split the
partitions — exactly like any other consumer group. Everything you learned in
[04 — Consumers](04-consumers.md) still applies.

## KStream vs KTable

| | KStream | KTable |
|---|---|---|
| A record means | "this happened" — an independent fact | "the value for K is now V" — an update |
| Analogy | an insert-only log | a row in a table, upserted |
| Two records, same key | two separate events | the second replaces the first |
| Backed by | a normal topic | a **compacted** topic |

That last row is not an analogy. A KTable *is* what you get by replaying a compacted topic, and
`toStream()` / `toTable()` convert between the two views of the same data.

## The topology

```java
builder.stream(STREAMS_INPUT, Consumed.with(Serdes.String(), Serdes.String()))
       .flatMapValues(line -> asList(line.toLowerCase().split("\\W+")))
       .filter((k, word) -> !word.isBlank())
       .map((k, word) -> new KeyValue<>(word, word))          // re-key
       .groupByKey(Grouped.with(Serdes.String(), Serdes.String()))
       .count(Materialized.as("word-counts-store"))            // stateful
       .toStream()
       .to(STREAMS_OUTPUT, Produced.with(Serdes.String(), Serdes.Long()));
```

Run it:

```bash
./run.sh --streams
curl -XPOST 'localhost:8080/api/produce/streams-input?text=kafka+streams+counts+words+kafka'
curl -s localhost:8080/api/streams/counts | jq
```

## Where the state lives, and why it survives a crash

`count()` keeps running totals in a **local RocksDB store on disk**. That alone would be lost if
the process died.

So every write to the store is *also* written to a **changelog topic** in Kafka —
`kafka-demo-streams-word-counts-store-changelog` — which is compacted. On restart, or when
another instance takes over the partition after a rebalance, the store is rebuilt by replaying
that changelog.

> Kafka is the durability layer. RocksDB is a fast local cache of it.

Look at the topics Streams created for you:

```bash
./scripts/kafka.sh topics | grep kafka-demo-streams
```

## Repartitioning: the topics you didn't ask for

`map((k, word) -> new KeyValue<>(word, word))` changes the key from "line" to "word".

For the count to be correct, every record with the same word must be processed by the same
task — which means it must be on the same partition. Streams cannot assume that after a re-key,
so it silently writes the re-keyed records to an internal **repartition topic** and reads them
back.

That extra round trip through Kafka is invisible in the code and very visible in your topic
list. It is also real latency and real disk. Knowing that `groupBy` (as opposed to
`groupByKey`) triggers it is the difference between a topology that scales and one that
mysteriously doesn't.

## Interactive queries

The running totals are not in a database — they're in this JVM. And you can read them
synchronously:

```java
ReadOnlyKeyValueStore<String, Long> store = streams.store(
        StoreQueryParameters.fromNameAndType(STORE_NAME, QueryableStoreTypes.keyValueStore()));
```

```bash
curl -s localhost:8080/api/streams/counts | jq
curl -s localhost:8080/api/streams/state  | jq
```

A Streams app can therefore serve its own aggregates with no external store at all. The caveat
when scaled out: each instance only holds the partitions it was assigned, so a query may land on
the wrong instance. `KafkaStreams.queryMetadataForKey(...)` tells you which host owns a key so
you can forward the request. With one instance, everything is local.

## Windowing

Not in this project, but this is the vocabulary:

- **Tumbling** — fixed, non-overlapping (every 5 minutes).
- **Hopping** — fixed size, overlapping (5-minute window, advancing every minute).
- **Sliding** — a window around each record.
- **Session** — grouped by activity, closed by a gap of inactivity.

The hard part is always **late-arriving records**: an event with a 10:00 timestamp that shows up
at 10:07. `grace period` decides how long a window stays open for stragglers, and
`suppress()` decides whether you emit a running result or wait for the final one. This
distinction — **event time** vs **processing time** — is where most streaming bugs live.

## Exactly-once, for free

```yaml
spring.kafka.streams.properties.processing.guarantee: exactly_once_v2
```

One line. Streams owns both ends of the pipeline, so it can wrap consume → process → produce →
commit-offset in a single Kafka transaction. Assembling the same thing by hand with a plain
consumer and producer is considerably more work
([06 — Delivery semantics](06-delivery-semantics.md)).

## When to use Streams instead of a plain consumer

**Use Streams** for joins between topics, aggregations, windowing, anything stateful, and
Kafka-to-Kafka pipelines that need exactly-once.

**Use a plain consumer** for "read a record, call a service, write to a database". Streams adds
a topology, a state directory, changelog topics and a rebalance protocol you don't need.

---

**Next:** [10 — Operations and the CLI](10-operations.md)
