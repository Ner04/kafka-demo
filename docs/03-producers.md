# 03 — Producers

Code: `config/KafkaProducerConfig.java`, `producer/OrderProducer.java`,
`partition/RegionPartitioner.java`

## What `send()` actually does

```
your thread                          producer I/O thread            broker (partition leader)
-----------                          -------------------            ------------------------
send(record)
  serialize key + value
  partitioner picks a partition
  append to the batch for that
    (topic, partition)
  return a CompletableFuture  ──────►
                                     batch is full, or linger.ms
                                     expired → ship it        ─────►  append to log
                                                                      replicate to followers
                                     ◄──────────────────────────────  ack: partition + offset
  future completes
```

Two consequences fall out of this picture:

- **`send()` is asynchronous by nature.** It returns as soon as the record is buffered — long
  before any broker has seen it. Ignoring the returned future means ignoring every possible
  failure.
- **Throughput comes from batching**, and batching only happens if you *don't* wait. A loop that
  sends and blocks on each future is roughly 100× slower than one that sends and collects
  futures, for the same cluster.

## The five producers in this project

`KafkaProducerConfig` defines five, so you can compare them directly:

| Bean | acks | idempotent | Point |
|---|---|---|---|
| `safeProducerFactory` (default) | all | yes | what you should use |
| `fireAndForgetProducerFactory` | 0 | no | never waits, never retries, loses data |
| `leaderAckProducerFactory` | 1 | no | leader-only durability |
| `customPartitionerProducerFactory` | all | yes | routes with `RegionPartitioner` |
| `transactionalProducerFactory` | all | yes | atomic multi-topic writes |

## acks

| Setting | The leader replies when… | Failure mode |
|---|---|---|
| `acks=0` | it has written the bytes to its socket | anything at all; you never find out |
| `acks=1` | it has appended to **its own** log | leader dies before followers copy → record gone |
| `acks=all` | every **in-sync replica** has it | none, short of losing the whole ISR at once |

`acks=all` is not slow in the way people expect. Followers fetch continuously, so the extra
latency is one round trip inside the datacenter, and batching amortises it. Use `acks=0` for
metrics and clickstream where 0.01% loss is cheaper than latency. Use it for nothing else.

```bash
curl -XPOST 'localhost:8080/api/produce/fire-and-forget?count=200'   # returns instantly, no offsets
curl -XPOST  localhost:8080/api/produce/sync | jq                     # returns partition + offset
```

## Idempotence: free, and you should turn it on

`enable.idempotence=true` (default since Kafka 3.0) gives the producer a **producer id** and
attaches a **per-partition sequence number** to every record. The broker remembers the last
sequence it saw and silently drops a duplicate.

Why you need it: with `acks=all` and retries, a lost *acknowledgement* — not a lost record —
makes the producer resend something the broker already has. Without idempotence that's a
duplicate; with it, it isn't. It also prevents reordering, because the broker rejects
out-of-sequence batches.

It forces `acks=all`, `retries=MAX_VALUE` and `max.in.flight ≤ 5`. That's why
`fireAndForgetProducerFactory` has to set `enable.idempotence=false` explicitly — otherwise the
client refuses to start.

## Batching, linger and compression

```java
props.put(ProducerConfig.LINGER_MS_CONFIG, 20);              // wait up to 20ms to fill a batch
props.put(ProducerConfig.BATCH_SIZE_CONFIG, 32 * 1024);      // per (topic, partition)
props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 32 * 1024 * 1024);
props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy");
```

- **`linger.ms`** is the single biggest throughput lever. `0` means "send immediately", which
  sounds good and is usually wrong: you pay a full round trip per record. `5`–`50` ms typically
  multiplies throughput several times for a latency cost nobody notices.
- **`batch.size`** is a per-partition cap in *bytes*. A batch ships when it's full or when
  `linger.ms` expires, whichever comes first.
- **Compression is applied per batch and stored compressed on the broker.** So bigger batches
  compress better, and compression saves disk and replication bandwidth, not just network.
  `snappy` and `lz4` are cheap; `zstd` compresses harder for more CPU.
- **`buffer.memory`** is the total buffer. When it fills, `send()` **blocks** for up to
  `max.block.ms` and then throws. That's back-pressure, and it is the correct behaviour — but
  it means `send()` is not always non-blocking, which surprises people.

## Retries and timeouts

- `delivery.timeout.ms` (120s here) is the real deadline: the total time `send()` may spend
  retrying before the future fails. It bounds `retries` and `request.timeout.ms` — set this one
  and let the others follow.
- With idempotence on, `retries=MAX_VALUE` is safe, because retries can no longer duplicate or
  reorder.

## Partitioning

Default: explicit partition → key hash → sticky. See
[02 — Topics and partitions](02-topics-partitions.md#keys-the-most-important-decision-you-make).

`RegionPartitioner` shows the custom case: it dedicates partition 0 to the "EU" region so a slow
EU consumer can never head-of-line block the rest of the world.

```bash
curl -XPOST localhost:8080/api/produce/custom-partitioner | jq '.[] | {key, partition}'
# EU records are all on partition 0; the rest are spread over 1 and 2
```

The catch is identical to the default partitioner's: the mapping is a function of the partition
count, so growing the topic moves keys. `RegionPartitionerTest` pins this behaviour down.

## Headers

Arbitrary `String → byte[]` metadata riding alongside the record. The right home for trace ids,
schema versions, tenant ids, retry counts — anything a consumer might want **without
deserializing the payload**.

```bash
curl -XPOST 'localhost:8080/api/produce/with-headers?traceId=abc-123' | jq
```

Spring's retry and DLT machinery is built almost entirely out of headers
(`kafka_dlt-original-topic`, `kafka_dlt-exception-message`, …).

## Serialization

Kafka stores `byte[]`. Serialization is purely a client concern.

This project uses Spring's `JsonSerializer` with `spring.json.add.type.headers=false` — that
setting matters, because writing the Java class name into a header couples every consumer to
your producer's package layout. Rename a class and downstream deserialization breaks.

For anything long-lived, the real answer is **Avro or Protobuf plus a Schema Registry**: a
schema you can evolve with compatibility rules, and payloads a fraction of JSON's size. JSON
here keeps the demo readable in `kafka-console-consumer`.

## Transactions

```bash
curl -XPOST 'localhost:8080/api/produce/transactional?fail=false'   # both topics get a record
curl -XPOST 'localhost:8080/api/produce/transactional?fail=true'    # neither does (to read_committed)
```

Covered in [06 — Delivery semantics](06-delivery-semantics.md). The one-line version: setting a
`transactional.id` lets you write to several topics atomically, and it only means anything to
consumers that set `isolation.level=read_committed`.

---

**Next:** [04 — Consumers](04-consumers.md)
