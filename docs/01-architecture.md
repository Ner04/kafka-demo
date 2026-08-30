# 01 — Broker, cluster, controller

## The one-sentence version

Kafka is a **distributed, replicated, append-only log** that many independent readers can read
at their own pace without consuming it.

Almost every design decision in Kafka follows from that sentence, and most confusion comes from
importing intuitions from message queues, where reading destroys.

---

## Broker

A **broker** is one Kafka server process. It:

- stores partition data as segment files on local disk,
- serves produce and fetch requests for the partitions it **leads**,
- replicates partitions it **follows** from their leaders,
- reports its state to the controller.

That is the whole job. There is no separate storage tier, no query engine, no routing layer. A
Kafka cluster is a set of brokers that agree on some metadata.

In `infra/docker-compose.yml` you have three of them: `broker1`, `broker2`, `broker3`, with ids
1, 2, 3. Look at them:

```bash
curl -s localhost:8080/api/cluster | jq
./scripts/kafka.sh quorum
```

## Controller and KRaft

One node is the **controller**. It owns the cluster's metadata — which topics exist, how many
partitions each has, where the replicas live, who leads what — and it runs leader elections when
a broker dies.

Before Kafka 3.3 this metadata lived in **ZooKeeper**, a separate system you had to run,
monitor, and upgrade. Since 3.3, **KRaft** replaces it: the controllers store metadata in their
own internal Raft-replicated log, inside Kafka itself. Fewer moving parts, faster failover, and
one less distributed system to understand.

Two things worth being clear about:

- **The controller is not in the data path.** Your records never touch it. It handles metadata,
  and a controller failover does not interrupt produce or consume traffic for partitions whose
  leaders are unaffected.
- **`process.roles=broker,controller`** in this compose file means each container does both
  jobs. That is fine for learning and small clusters. Large production clusters usually run
  three dedicated controllers separately, so metadata work is isolated from data load.

Kill the controller and watch a new one take over within a second or two:

```bash
curl -s localhost:8080/api/cluster | jq '.controllerId'
docker stop kafka-broker1      # assuming 1 was the controller
curl -s localhost:8080/api/cluster | jq '.controllerId'   # someone else now
docker start kafka-broker1
```

## Bootstrap servers are not "the cluster"

```yaml
bootstrap-servers: localhost:9092,localhost:9094,localhost:9096
```

This list is a **phone book, not a connection pool**. A client contacts any one of these, asks
for cluster metadata, learns the full broker list and which broker leads which partition, and
from then on connects **directly to the leader** of every partition it cares about.

So:

- listing all three only helps if one is down at the moment you start;
- a client that reached the cluster once no longer depends on the bootstrap list;
- and if a broker advertises an address the client cannot reach, the client will connect to
  bootstrap fine and then fail mysteriously on the first send. Which brings us to:

## The listener trap (read this before debugging Docker)

Each broker in the compose file advertises **two** addresses:

```yaml
KAFKA_LISTENERS:            PLAINTEXT://broker1:19092,CONTROLLER://broker1:9093,PLAINTEXT_HOST://0.0.0.0:9092
KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://broker1:19092,PLAINTEXT_HOST://localhost:9092
```

- `PLAINTEXT` → `broker1:19092`, resolvable **inside** the Docker network. Brokers use this to
  replicate from each other, and kafka-ui uses it.
- `PLAINTEXT_HOST` → `localhost:9092`, resolvable **from your Mac**. The Spring app uses this.

The reason this matters: **advertised listeners are what the broker tells clients to use.** If
a broker advertises `broker1:19092` to your Mac, your Mac will resolve `broker1` — fail — and
you get "connection refused" or an infinite metadata-refresh loop, *even though the bootstrap
connection worked*. This single mismatch is the cause of most "Kafka works in Docker but not
from my app" problems.

## What is on disk

For a topic `orders` with 3 partitions, replicated 3 times, each broker holds directories like:

```
/tmp/kraft-combined-logs/orders-0/
    00000000000000000000.log     the records themselves, appended
    00000000000000000000.index   offset -> byte position
    00000000000000000000.timeindex  timestamp -> offset   (this is what seek-to-time uses)
```

Have a look:

```bash
docker exec kafka-broker1 ls -la /tmp/kraft-combined-logs | head -20
docker exec kafka-broker1 ls -la /tmp/kraft-combined-logs/orders-0
```

A partition is literally a directory of append-only segment files. The `.log` file is written
sequentially and read sequentially, which is why Kafka is fast on spinning disks and why it can
hand pages straight to the network socket without copying them through user space.

## Internal topics

Kafka stores its own state in Kafka:

```bash
./scripts/kafka.sh topics | grep __
```

- **`__consumer_offsets`** — every consumer group's committed position, as a compacted topic
  keyed by (group, topic, partition). "Committing an offset" is producing a record here.
- **`__transaction_state`** — the transaction coordinator's log.

Once you notice that offsets are just records in a compacted topic, a lot of Kafka's behaviour
stops being magic: offsets survive restarts because the topic is replicated; you can reset them
because they're just data; and a group's offsets expire because that topic has retention.

---

**Next:** [02 — Topics, partitions and offsets](02-topics-partitions.md)
