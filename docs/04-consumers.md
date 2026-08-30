# 04 — Consumers, groups, offsets and rebalancing

Code: `config/KafkaConsumerConfig.java`, everything in `consumer/`

## The consumer loop

A consumer is a single-threaded loop calling `poll()`. On the first poll it:

1. finds its **group coordinator** — a broker chosen by hashing the group id,
2. joins the **consumer group**,
3. is **assigned** a set of partitions,
4. fetches from the **leader** of each assigned partition,
5. hands records to your code,
6. commits how far it has got.

Nothing here is push. The broker never sends you anything you did not ask for, which is why a
slow consumer can fall behind but can never be overwhelmed.

## The rule that answers most questions

> **Within one consumer group, each partition is owned by exactly one consumer.**

Therefore, for a 3-partition topic:

| Consumers in the group | Result |
|---|---|
| 1 | it owns all 3 partitions |
| 2 | one owns 2, the other owns 1 |
| 3 | 1:1 — the sweet spot |
| 4 | three work, **one sits completely idle, forever** |

Partition count is the hard ceiling on parallelism inside a group. Adding consumers past it does
nothing at all.

And across groups: **every group gets its own copy of every record, with its own offsets.**
`BasicOrderConsumer` and `TypedOrderConsumer` in this project read the same topic in different
groups; neither one "uses up" the messages. That is the whole difference between a log and a
queue.

Watch it:

```bash
curl -XPOST localhost:8080/api/consumers/concurrent-orders/start
curl -s localhost:8080/api/consumers | jq '.[] | {id, groupId, assignedPartitions}'
```

## group.id

The single most consequential string in a consumer's configuration. It is the identity under
which offsets are committed.

- Change it → the consumer has no committed offset, and with `auto.offset.reset=earliest`
  replays the entire retained topic.
- Two processes sharing it → they split the partitions.
- Two processes with different ones → each gets everything.

## Offsets and commits

A committed offset is "the offset I will resume **from**" — i.e. last processed + 1. It is
stored as a record in the internal compacted topic `__consumer_offsets`.

`auto.offset.reset` only applies when there is **no** committed offset for the group:

- `earliest` — start at the oldest retained record,
- `latest` — start at the end; a new group sees only new traffic,
- `none` — throw.

Once a group has committed even once, this setting is irrelevant to it.

### Commit strategies, and what each one guarantees

| AckMode / setting | When the offset is committed | Semantics |
|---|---|---|
| `enable.auto.commit=true` | on a 5s timer, during `poll()`, for the **previous** poll | **at-most-once** |
| `RECORD` | after each listener invocation returns | at-least-once |
| `BATCH` | after the whole poll's records are processed | at-least-once |
| `MANUAL` / `MANUAL_IMMEDIATE` | when you call `ack.acknowledge()` | you decide |

`AutoCommitConsumer` exists in this project purely so you can recognise the first row in the
wild. Its failure mode: poll returns 50 records, the timer commits offset+50, your code crashes
on record 3, and records 3–50 are never processed and never redelivered.

Everything else here uses `MANUAL_IMMEDIATE` and acknowledges **after** the work:

```java
// BasicOrderConsumer
process(record);
ack.acknowledge();   // move this line above process() and you have at-most-once
```

That one line is the whole difference between at-least-once and at-most-once.

## Rebalancing

A **rebalance** is the group redistributing partitions among its members. It happens when:

- a consumer joins (you start a listener, or deploy another pod),
- a consumer leaves cleanly (graceful shutdown sends LeaveGroup),
- a consumer is **presumed dead**,
- partitions are added to a subscribed topic.

"Presumed dead" has two independent causes, and the second is the one that bites:

- **`session.timeout.ms`** (45s) — no heartbeat. Heartbeats run on a background thread, so this
  really does mean the process is gone or partitioned.
- **`max.poll.interval.ms`** (5 min) — the process is alive and heartbeating, but hasn't called
  `poll()` again, because your listener is still working. Kafka evicts it anyway.

The second one produces the classic **rebalance storm**: processing is slow, the consumer is
evicted mid-batch, its partitions move, the new owner is equally slow, and the group never
stabilises — while every health check says the app is fine.

The fix is nearly always **lower `max.poll.records`**, not raise the timeout. Ten records that
take 30 seconds each is 5 minutes of work per poll; fifty is 25 minutes.

`SlowConsumer` lets you walk right up to this line:

```bash
curl -XPOST localhost:8080/api/consumers/slow-orders/start
curl -XPOST 'localhost:8080/api/consumers/slow/delay?ms=1000'   # lag grows, no rebalance
curl -XPOST 'localhost:8080/api/consumers/slow/delay?ms=7000'   # now watch the app log
```

### Eager vs cooperative

- **Eager** (`RangeAssignor`, `RoundRobinAssignor`): on any membership change, *every* consumer
  revokes *every* partition, then they are redistributed. "Stop the world" — the whole group
  pauses for the duration.
- **Cooperative** (`CooperativeStickyAssignor`): only the partitions that actually need to move
  are revoked. Consumers keep what they had. Rebalances become nearly invisible.

Everything here uses cooperative except `AutoCommitConsumer`, which deliberately uses
`RangeAssignor` so you can compare the log output.

### Static membership

`group.instance.id` gives a consumer a stable identity across restarts, so a rolling deploy
doesn't trigger two rebalances per pod. Worth knowing; not demonstrated here.

## Pause vs stop

Both are exposed on `/api/consumers/{id}/…` and they are not the same thing:

- **stop** — leaves the group. Triggers a rebalance. Its partitions go to someone else.
- **pause** — stays in the group, keeps heartbeating, stops fetching. **No rebalance.** Nobody
  takes over its partitions; they simply accumulate lag.

Pause is what you want for back-pressure ("my database is down, hold on"). Stop is what you want
for shutdown. Reaching for stop when you meant pause is how a brief downstream outage turns into
a rebalance storm.

## Concurrency

`ConcurrentKafkaListenerContainerFactory.setConcurrency(3)` starts **three consumers on three
threads in one JVM**, all in the same group. It's the same as running three pods, from Kafka's
point of view.

`ConcurrentOrderConsumer` logs which thread handled which partition, and prints assignment
changes as they happen:

```bash
curl -XPOST localhost:8080/api/consumers/concurrent-orders/start
curl -XPOST 'localhost:8080/api/produce/async?count=60'
curl -s localhost:8080/api/overview | jq '.threadAssignments, .threadCounts'
```

Set concurrency to 5 against a 3-partition topic and two threads will start, join, be assigned
nothing, and idle forever.

## Batch listeners

`BatchOrderConsumer` takes `List<ConsumerRecord<…>>` — everything one poll returned. This is how
you get throughput when downstream work amortises: one bulk insert instead of 500 single-row
inserts.

Two things to keep in mind:

- **Failure granularity.** One ack covers the whole list, so a failure on record 400 replays all
  500. Make processing idempotent, or don't batch.
- **A batch is not ordered.** One poll routinely returns records from several partitions,
  interleaved. Order holds *within* each partition's slice, never across the batch.

## Seeking: the thing queues can't do

Records are not removed when read. A group's position is just a number. Change the number and
you change what happens next — nothing is destroyed, nothing is re-sent by the broker, you
simply start fetching from a different place in a file that was always there.

```bash
curl -XPOST localhost:8080/api/consumers/seekable-orders/start
curl -XPOST localhost:8080/api/consumers/seek/beginning              # replay everything retained
curl -XPOST 'localhost:8080/api/consumers/seek/offset?partition=0&offset=10'
curl -XPOST 'localhost:8080/api/consumers/seek/timestamp?minutesAgo=10'
curl -XPOST localhost:8080/api/consumers/seek/end                    # abandon the backlog
```

Seeking to a **timestamp** is the one you'll actually use during an incident, because you know
*when* things went wrong, not at which offset. Kafka resolves it using the `.timeindex` file
each segment carries.

`SeekableConsumer` shows the mechanics: implement `ConsumerSeekAware`, keep the
`ConsumerSeekCallback` you're handed on assignment, and call it later. Seeks requested from
another thread are queued and applied by the consumer thread on its next poll — the Kafka
consumer is not thread-safe and Spring is careful about that for you.

## Manual assignment

`ManualAssignmentConsumer` uses `@TopicPartition` to pin itself to partition 0. That bypasses
the group protocol entirely: no coordinator, no rebalancing, no failover, and `initialOffset="0"`
means it replays from the start on every boot regardless of committed offsets.

Right for replaying one partition to debug it, or a static one-partition-per-pod deployment.
Wrong for anything that needs to scale or survive a crash.

---

**Next:** [05 — Replication, leaders and ISR](05-replication-and-isr.md)
