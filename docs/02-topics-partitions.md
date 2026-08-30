# 02 — Topics, partitions, offsets and keys

## A topic is a name

At the API level, that's all it is. Physically it's a set of numbered **partitions**, and each
partition is an append-only log on disk on some broker. "Publishing to a topic" always means
"appending to exactly one partition of it".

The topics in this project (`config/Topics.java`, created by `config/KafkaTopicsConfig.java`):

| Topic | Partitions | RF | Why |
|---|---|---|---|
| `orders` | 3 | 3 | the workhorse — one partition led by each broker |
| `payments` | 2 | 3 | 2 partitions on 3 brokers: one broker leads none of it |
| `single-partition-demo` | 1 | 3 | total ordering, one useful consumer |
| `user-profiles-compacted` | 3 | 3 | `cleanup.policy=compact` |
| `short-retention-demo` | 1 | 3 | `retention.ms=60000` |
| `unreliable-orders` | 3 | 3 | feeds the retry/DLT machinery |

## Partition

The partition is the unit of **three** things at once, and conflating them causes most design
mistakes:

1. **Ordering.** Records in a partition have a strict, permanent order. Across partitions there
   is no order at all — not even an approximate one.
2. **Parallelism.** Within a consumer group, one partition is read by exactly one consumer.
   Partition count is therefore a hard ceiling on how many consumers can work in parallel.
3. **Storage.** A partition lives entirely on one set of brokers, so a single partition cannot
   be bigger than one broker's disk.

## Offset

An **offset** is a record's position within its partition: 0, 1, 2, … It is assigned by the
leader at append time, and it never changes.

There is **no such thing as "offset 5 of a topic"**. An address is always
`(topic, partition, offset)`.

Deleting records — by retention or compaction — does not renumber anything. It only means that
low offsets stop existing. That's why `endOffset - beginningOffset` is an *approximate* record
count, which is exactly what the dashboard's `records` column says.

```bash
./scripts/kafka.sh offsets orders
```

## Keys: the most important decision you make

When a producer sends a record, the partition is chosen like this:

1. Explicit partition given? → use it.
2. Key present? → `murmur2(keyBytes) % numPartitions`.
3. No key? → the **sticky partitioner**: fill one partition's batch, then move to another. Not
   round-robin per record — round-robin per *batch*, which is much faster.

So:

> **Same key → same partition → guaranteed order.**

Prove it:

```bash
curl -XPOST 'localhost:8080/api/produce/keyed?key=EU&count=5'   | jq '.[].partition'   # all identical
curl -XPOST 'localhost:8080/api/produce/unkeyed?count=5'        | jq '.[].partition'   # scattered
```

This is why the key is usually an entity id — customer, account, device, order. It gives you
ordering exactly where ordering means something (all events for *this* customer in sequence)
while letting different entities be processed in parallel.

### The hot-partition problem

Hashing is uniform over *keys*, not over *traffic*. If one customer is 40% of your volume, one
partition gets 40% of your records and one consumer in the group does 40% of the work while the
others idle. Adding partitions doesn't help — that key still hashes to exactly one of them.

Fixes, in rough order of preference: a compound key (`customerId + ":" + bucket`) that trades
some ordering for spread; a custom partitioner that isolates the hot key
(`partition/RegionPartitioner.java` does exactly this for the "EU" region); or accepting the
skew and sizing for it.

## Choosing a partition count

More partitions buy you parallelism and cost you:

- open file handles and memory on every broker,
- longer leader elections when a broker dies (every partition it led needs one),
- more work in every rebalance,
- and **no global ordering**, ever.

Reasonable starting points: enough partitions for your expected peak consumer count, times ~2
for headroom. For most services that's somewhere between 6 and 30, not 1000.

## You can add partitions. You can never remove them. And adding them hurts.

```bash
./scripts/kafka.sh describe orders                 # 3 partitions
./scripts/kafka.sh add-partitions orders 6
./scripts/kafka.sh describe orders                 # 6 partitions
```

Now `murmur2(key) % 6` ≠ `murmur2(key) % 3` for most keys. Records for a given key that were
written before the change are on the old partition; new ones go somewhere else. **Per-key
ordering is broken across that boundary, permanently, for data already written.** Nothing warns
you. Nothing fixes it afterwards.

This is why partition count is a design decision, not a tuning knob — and why the honest advice
is to over-provision slightly at creation time rather than resize later.

(If you ran the command above, reset with
`docker compose -f infra/docker-compose.yml down` before continuing the labs.)

## Replication factor

`replicas(3)` means three brokers hold a copy of every partition: one **leader** and two
**followers**. It cannot exceed the number of brokers. Covered properly in
[05 — Replication and ISR](05-replication-and-isr.md).

## min.insync.replicas

A *topic-level* setting that only does anything when a producer uses `acks=all`. It says: how
many replicas must have the record before the write is acknowledged.

`RF=3` + `min.insync.replicas=2` is the standard durable combination. It survives one broker
failing, and when two have failed it **refuses writes** (`NOT_ENOUGH_REPLICAS`) rather than
accepting data it cannot protect. That refusal is a feature — see `./scripts/chaos.sh kill-two`.

---

**Next:** [03 — Producers](03-producers.md)
