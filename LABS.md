# Labs

Seventeen experiments, roughly in dependency order. Each one takes a few minutes and ends with
something you *saw*, not something you read.

**Setup for all of them:**

```bash
docker compose -f infra/docker-compose.yml up -d     # wait ~30s for healthy
mvn spring-boot:run                                  # or ./run.sh
open http://localhost:8080
```

Keep the dashboard visible. Most labs are "run this, watch that change".

Labs 01–08 are the core. 17 is destructive — save it for last.

---

## Lab 01 — Look at the cluster

**Goal:** see that a Kafka cluster is brokers, partitions, leaders and replicas, and nothing else.

```bash
curl -s localhost:8080/api/cluster | jq
./scripts/kafka.sh describe orders
docker exec kafka-broker1 ls /tmp/kraft-combined-logs | head
```

**Watch:** three brokers, exactly one marked `controller`. `orders` has 3 partitions, each with
`Leader:` a different broker and `Replicas: 1,2,3` / `Isr: 1,2,3`. On disk, each partition is a
directory of `.log`, `.index` and `.timeindex` files.

**Takeaway:** leadership is spread across brokers on purpose — that's how load is balanced. A
partition is a directory of append-only files, not an abstraction over one.

**Now kill the controller:**

```bash
curl -s localhost:8080/api/cluster | jq '.controllerId'
docker stop kafka-broker1      # if 1 was the controller
sleep 5
curl -s localhost:8080/api/cluster | jq '.controllerId'
docker start kafka-broker1
```

A new controller is elected in seconds, and no produce or consume traffic was interrupted — the
controller is not in the data path.

📖 [docs/01-architecture.md](docs/01-architecture.md)

---

## Lab 02 — Keys decide partitions; partitions decide ordering

**Goal:** internalise the single most important producer rule.

```bash
curl -sXPOST 'localhost:8080/api/produce/keyed?key=EU&count=5'   | jq '[.[] | .partition]'
curl -sXPOST 'localhost:8080/api/produce/keyed?key=US&count=5'   | jq '[.[] | .partition]'
curl -sXPOST 'localhost:8080/api/produce/unkeyed?count=8'        | jq '[.[] | .partition]'
```

**Watch:** every `EU` record on one partition, every `US` record on one partition (maybe a
different one), and the unkeyed records scattered. Within a key, offsets increase monotonically.

**Takeaway:** same key → same partition → guaranteed order. No key → no ordering guarantee at
all. Choosing the key *is* choosing your ordering guarantees.

**Then the custom partitioner:**

```bash
curl -sXPOST localhost:8080/api/produce/custom-partitioner | jq '[.[] | {key, partition}]'
```

Every `EU` record on partition 0, by business rule rather than by hash — how you isolate a hot
or latency-sensitive key.

📖 [docs/02-topics-partitions.md](docs/02-topics-partitions.md) ·
[docs/03-producers.md](docs/03-producers.md)

---

## Lab 03 — Two groups, one topic, zero interference

**Goal:** see why Kafka is a log and not a queue.

```bash
curl -s localhost:8080/api/groups | jq '.[] | {groupId, totalLag}'
curl -sXPOST 'localhost:8080/api/produce/async?count=20' >/dev/null
```

**Watch:** in the live feed, the same record appears twice — once for `[orders-basic]`, once for
`[orders-typed]`. Both groups have their own committed offsets on the dashboard.

**Takeaway:** every consumer group gets its own copy of every record and its own offsets.
Consuming does not remove anything. Adding a new consumer of an existing topic is a zero-risk
operation — you cannot starve the existing ones.

📖 [docs/04-consumers.md](docs/04-consumers.md)

---

## Lab 04 — Partitions cap parallelism

**Goal:** watch three threads split three partitions, and a fourth do nothing.

```bash
curl -XPOST localhost:8080/api/consumers/concurrent-orders/start
sleep 3
curl -s localhost:8080/api/overview | jq '.threadAssignments'
curl -sXPOST 'localhost:8080/api/produce/async?count=90' >/dev/null
sleep 3
curl -s localhost:8080/api/overview | jq '.threadCounts'
```

**Watch:** three threads, one partition each, each having handled roughly a third of the records.

**Then break it:** in `KafkaConsumerConfig.concurrentListenerFactory()`, change
`setConcurrency(3)` to `setConcurrency(5)`, restart, and start the listener again. Two threads
join the group, are assigned nothing, and idle forever.

**Takeaway:** partition count is a hard ceiling on parallelism within a group. Threads and pods
beyond that number are pure cost.

📖 [docs/04-consumers.md](docs/04-consumers.md#the-rule-that-answers-most-questions)

---

## Lab 05 — Watch a rebalance happen

**Goal:** see partitions move between consumers, live.

Keep the dashboard's **Consumers** panel visible.

```bash
curl -XPOST localhost:8080/api/consumers/seekable-orders/start    # joins orders-seekable
curl -XPOST localhost:8080/api/consumers/concurrent-orders/stop   # leaves orders-concurrent
curl -XPOST localhost:8080/api/consumers/concurrent-orders/start  # rejoins
```

**Watch:** the `assigned` column changing, and `REBALANCE` lines in the live feed naming which
consumer was assigned or revoked which partitions.

**Now the important distinction:**

```bash
curl -XPOST localhost:8080/api/consumers/basic-orders/pause
curl -sXPOST 'localhost:8080/api/produce/async?count=30' >/dev/null
curl -s localhost:8080/api/groups | jq '.[] | select(.groupId=="orders-basic") | .totalLag'
curl -XPOST localhost:8080/api/consumers/basic-orders/resume
```

**Watch:** lag grows while paused, and **no rebalance happens**. The consumer keeps its
partitions and its group membership; it just stops fetching. On resume it continues from exactly
where it was.

**Takeaway:** *stop* leaves the group and triggers a rebalance. *Pause* is back-pressure with no
rebalance. Confusing the two turns a brief downstream outage into a rebalance storm.

📖 [docs/04-consumers.md](docs/04-consumers.md#rebalancing)

---

## Lab 06 — Make lag, then drain it

**Goal:** understand the one metric you'll actually be paged on.

```bash
curl -XPOST localhost:8080/api/consumers/slow-orders/start
curl -XPOST 'localhost:8080/api/consumers/slow/delay?ms=1000'
curl -sXPOST 'localhost:8080/api/produce/async?count=200' >/dev/null

watch -n 2 "curl -s localhost:8080/api/groups | jq '.[] | select(.groupId==\"orders-slow\") | {state, totalLag}'"
```

**Watch:** lag climbing to ~200 and draining at one record per second, while every other group
stays at zero. On the dashboard, the lag bars per partition.

**Then push it too far:**

```bash
curl -XPOST 'localhost:8080/api/consumers/slow/delay?ms=7000'
curl -sXPOST 'localhost:8080/api/produce/async?count=100' >/dev/null
# watch the application log
```

With `max.poll.records=50` and 7s per record, one poll's work is ~6 minutes — past
`max.poll.interval.ms`. The coordinator declares the consumer dead and rebalances, repeatedly,
while the app is perfectly healthy.

```bash
curl -XPOST 'localhost:8080/api/consumers/slow/delay?ms=0'
```

**Takeaway:** lag = `endOffset - committedOffset`, per group per partition. The fix for
"rebalance storm while processing is fine" is almost always to lower `max.poll.records`, not to
raise the timeout.

📖 [docs/04-consumers.md](docs/04-consumers.md#rebalancing)

---

## Lab 07 — Kill a broker

**Goal:** the payoff lab. Watch leader election and ISR shrink in real time.

```bash
curl -s localhost:8080/api/topics/orders | jq '.partitions[] | {partition, leaderId, isr}'
./scripts/chaos.sh kill 2
sleep 10
curl -s localhost:8080/api/topics/orders | jq '.partitions[] | {partition, leaderId, isr, underReplicated}'
curl -sXPOST 'localhost:8080/api/produce/async?count=20' >/dev/null    # still works
```

**Watch:**

- partitions that broker 2 **led** now have a different `leaderId`, chosen from the ISR;
- partitions it merely **replicated** show `isr: [1,3]` against `replicas: [1,2,3]` —
  under-replicated, flagged in orange on the dashboard;
- producing and consuming carry on with no application changes and no data loss.

```bash
./scripts/chaos.sh revive 2
sleep 20
curl -s localhost:8080/api/topics/orders | jq '.partitions[] | {partition, leaderId, isr}'
./scripts/kafka.sh leader-election      # hand leadership back to the preferred replicas
```

**Now the subtler version:**

```bash
./scripts/chaos.sh pause 2      # frozen, not dead
```

Nothing happens for ~30 seconds — no error, no election. Then broker 2 is quietly dropped from
the ISR for falling behind. A slow broker is harder to detect than a dead one, which is exactly
why ISR membership is defined by *time behind* rather than by liveness.

```bash
./scripts/chaos.sh unpause 2
```

**Takeaway:** with RF 3 and `acks=all`, losing a broker is a non-event. Under-replicated
partitions are the alert that tells you it happened.

📖 [docs/05-replication-and-isr.md](docs/05-replication-and-isr.md)

---

## Lab 08 — Kill two brokers, and be glad it fails

**Goal:** see `min.insync.replicas` protecting you.

```bash
./scripts/chaos.sh kill-two
curl -sXPOST localhost:8080/api/produce/sync | jq          # FAILS: NOT_ENOUGH_REPLICAS
curl -sXPOST 'localhost:8080/api/produce/fire-and-forget?count=5' | jq   # "succeeds"
./scripts/chaos.sh revive-all
```

**Watch:** the first call returns a 503 naming `NOT_ENOUGH_REPLICAS`. The second returns success
instantly — and those five records do not exist anywhere.

**Takeaway:** with `acks=all` and `min.insync.replicas=2`, Kafka refuses a write it cannot make
durable rather than accepting it and losing it later. A system that stayed "up" here would be
lying to you. And `acks=0` is exactly that lie, by configuration.

📖 [docs/05-replication-and-isr.md](docs/05-replication-and-isr.md) ·
[docs/03-producers.md](docs/03-producers.md#acks)

---

## Lab 09 — Compare acks and batching

**Goal:** feel the cost of durability and the value of batching.

```bash
time curl -sXPOST 'localhost:8080/api/produce/fire-and-forget?count=500' >/dev/null   # acks=0
time curl -sXPOST 'localhost:8080/api/produce/async?count=500' >/dev/null             # acks=all, batched
for i in $(seq 1 20); do curl -sXPOST localhost:8080/api/produce/sync >/dev/null; done  # 20 blocking sends
```

**Watch:** the async batch of 500 finishes in about the time 20 synchronous sends take. Look at
`latencyMs` in a sync response — that's one full round trip, per record, with no batching
possible.

**Takeaway:** `acks=all` is not what makes producers slow. *Waiting* is. Throughput comes from
letting `linger.ms` fill batches while you carry on.

📖 [docs/03-producers.md](docs/03-producers.md)

---

## Lab 10 — Retries and the dead-letter topic

**Goal:** watch a failing record walk through retry topics instead of blocking a partition.

```bash
curl -XPOST 'localhost:8080/api/consumers/unreliable/fail-every?always=true'
curl -sXPOST 'localhost:8080/api/produce/unreliable?count=3' >/dev/null
sleep 20
./scripts/kafka.sh topics | grep unreliable
./scripts/kafka.sh consume-from-start unreliable-orders-dlt     # ctrl-c to stop
```

**Watch:** the live feed shows each record failing on `unreliable-orders`, then reappearing on
`unreliable-orders-retry-0`, `-retry-1`, `-retry-2` with growing gaps, then landing on the DLT
with its original topic and exception in the headers. Meanwhile the main topic's lag stays at
zero — nothing was blocked.

```bash
curl -XPOST 'localhost:8080/api/consumers/unreliable/fail-every?n=3'
```

**Takeaway:** non-blocking retries move the record rather than holding it. The price is that
**ordering is lost for retried records** — record 100 comes back after 101. If you need strict
per-key ordering you must block and accept the stall; there is no setting that gives you both.

📖 [docs/07-errors-retries-dlt.md](docs/07-errors-retries-dlt.md)

---

## Lab 11 — The poison pill

**Goal:** see the failure that happens *before* your listener runs.

```bash
./scripts/kafka.sh produce orders
> bad:this is definitely not json
> bad2:{"broken":
# ctrl-d
```

**Watch:** `TypedOrderConsumer` (which deserializes to `OrderEvent`) hits a deserialization
failure. Because its factory wraps the deserializer in `ErrorHandlingDeserializer`, this becomes
a normal exception the error handler can deal with — and the offset advances.

Now imagine it without that wrapper: the failure happens before any listener code, the offset
never moves, and the consumer retries the same record forever at full speed.

**Takeaway:** always wrap value deserializers in `ErrorHandlingDeserializer`. It costs one line
and prevents the most annoying failure mode in Kafka.

📖 [docs/07-errors-retries-dlt.md](docs/07-errors-retries-dlt.md#the-poison-pill)

---

## Lab 12 — Transactions, and the setting everyone forgets

**Goal:** see that transactions are meaningless without `isolation.level=read_committed`.

```bash
curl -sXPOST 'localhost:8080/api/produce/transactional?fail=false' | jq
# live feed: BOTH [payments-read-committed] and [payments-read-uncommitted] react

curl -sXPOST 'localhost:8080/api/produce/transactional?fail=true' | jq
# live feed: ONLY [payments-read-uncommitted] reacts
```

**Watch:** the aborted transaction's record is physically on the log — the `read_uncommitted`
consumer processes it happily — but the `read_committed` consumer never sees it.

**Takeaway:** the producer marks records; the *consumer* decides whether the marks matter.
`read_uncommitted` is the default. Turning on transactions and forgetting this buys you nothing.

📖 [docs/06-delivery-semantics.md](docs/06-delivery-semantics.md)

---

## Lab 13 — Retention

**Goal:** watch records expire, and see that offsets don't renumber.

```bash
curl -sXPOST 'localhost:8080/api/produce/short-retention?text=goodbye' >/dev/null
./scripts/kafka.sh offsets short-retention-demo
# wait 90 seconds
./scripts/kafka.sh offsets short-retention-demo
```

**Watch:** `earliest` has moved forward; `latest` has not moved back. The record is gone, its
offset is not reused, and nothing was renumbered.

**Takeaway:** retention deletes whole closed **segments**, not individual records — which is why
this topic sets `segment.ms=20000` as well as `retention.ms=60000`. And retention is a deadline
for your consumers: a group that lags longer than the retention window starts silently skipping
records that were deleted before it arrived.

📖 [docs/08-retention-compaction.md](docs/08-retention-compaction.md)

---

## Lab 14 — Compaction and tombstones

**Goal:** see a topic used as a durable key-value map.

```bash
for i in $(seq 1 20); do
  curl -sXPOST "localhost:8080/api/produce/profile?userId=u1&value=v$i" >/dev/null
done
curl -sXPOST 'localhost:8080/api/produce/profile?userId=u2&value=hello' >/dev/null

curl -s localhost:8080/api/materialized-profiles | jq
curl -s localhost:8080/api/topics/user-profiles-compacted | jq '.totalRecords'
# wait a minute or two for the log cleaner
curl -s localhost:8080/api/topics/user-profiles-compacted | jq '.totalRecords'   # smaller
```

**Then delete a key:**

```bash
curl -sXPOST 'localhost:8080/api/produce/profile/delete?userId=u1' >/dev/null
curl -s localhost:8080/api/materialized-profiles | jq     # u1 is gone
```

**Watch:** the record count shrinks without you deleting anything, and the in-memory view —
built purely by replaying the log — always shows the latest value per key.

**Takeaway:** compaction turns a topic into a snapshot you can rebuild from offset 0. A `null`
value is a tombstone. This is how `__consumer_offsets` works, and how Kafka Streams state stores
survive a crash.

📖 [docs/08-retention-compaction.md](docs/08-retention-compaction.md)

---

## Lab 15 — Time travel

**Goal:** do the thing a message queue cannot do.

```bash
curl -XPOST localhost:8080/api/consumers/seekable-orders/start
sleep 3
curl -XPOST localhost:8080/api/consumers/seek/beginning
# the live feed replays the whole topic

curl -XPOST 'localhost:8080/api/consumers/seek/timestamp?minutesAgo=10'
curl -XPOST 'localhost:8080/api/consumers/seek/offset?partition=0&offset=5'
curl -XPOST localhost:8080/api/consumers/seek/end
```

Or from the CLI, with the consumer stopped:

```bash
curl -XPOST localhost:8080/api/consumers/basic-orders/stop
./scripts/kafka.sh reset-offsets orders-basic orders earliest
curl -XPOST localhost:8080/api/consumers/basic-orders/start
```

**Watch:** records you have already processed come back — the broker did not resend anything, it
just served a different range of the same file.

**Takeaway:** a consumer group's position is a number you own. Reprocessing is a normal
operation, not a recovery hack. `--to-datetime` is the one you'll reach for in an incident,
because you know *when* things broke.

📖 [docs/04-consumers.md](docs/04-consumers.md#seeking-the-thing-queues-cant-do)

---

## Lab 16 — Kafka Streams

**Goal:** stateful processing, and the topics it creates behind your back.

Restart the app with Streams on:

```bash
./run.sh --streams --no-docker
```

```bash
curl -sXPOST 'localhost:8080/api/produce/streams-input?text=kafka+is+a+log+kafka+is+not+a+queue' >/dev/null
sleep 3
curl -s localhost:8080/api/streams/counts | jq
./scripts/kafka.sh topics | grep kafka-demo-streams
./scripts/kafka.sh consume-from-start streams-word-counts
```

**Watch:** the counts are queryable over HTTP straight from a local RocksDB store — no database.
And `./scripts/kafka.sh topics` now shows a **repartition** topic and a **changelog** topic you
never asked for.

**Takeaway:** the changelog topic is why state survives a crash — Kafka is the durability layer,
RocksDB is a local cache of it. The repartition topic is the hidden cost of re-keying with
`map`/`groupBy`.

📖 [docs/09-streams.md](docs/09-streams.md)

---

## Lab 17 — Break ordering by resizing a topic (destructive)

**Goal:** understand why partition count is a design decision, not a tuning knob.

```bash
curl -sXPOST 'localhost:8080/api/produce/keyed?key=EU&count=5' | jq '[.[] | .partition]'   # e.g. all 2
./scripts/kafka.sh add-partitions orders 6
curl -sXPOST 'localhost:8080/api/produce/keyed?key=EU&count=5' | jq '[.[] | .partition]'   # e.g. all 5
```

**Watch:** the same key now maps to a different partition, because `murmur2(key) % 6` ≠
`murmur2(key) % 3`. The old `EU` records are on partition 2, the new ones on partition 5, and no
consumer will ever see them in the order they were written.

Nothing warned you. Nothing can fix it for data already written.

**Reset before doing anything else:**

```bash
docker compose -f infra/docker-compose.yml down
docker compose -f infra/docker-compose.yml up -d
```

**Takeaway:** you can add partitions and you can never remove them, and adding them permanently
breaks per-key ordering across the boundary. Over-provision slightly at creation time.

📖 [docs/02-topics-partitions.md](docs/02-topics-partitions.md)

---

## Where to go next

- Read the code in the order the README's Layout section lists it — it's arranged to be read.
- Then go through [docs/10-operations.md](docs/10-operations.md) with the CLI open, because the
  CLI is what you'll have when something is on fire.
- Then: Schema Registry and Avro, Kafka Connect, multi-datacenter replication (MirrorMaker 2),
  and quotas/ACLs. None of them change what you've learned here — they build on it.
