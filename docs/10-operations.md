# 10 — Operations: the CLI and the metrics that matter

Kafka's own tools live inside the broker containers. `scripts/kafka.sh` wraps them; learn the
underlying commands, because they are what you'll have during an incident.

```bash
./scripts/kafka.sh help
```

## Topics

```bash
# list
kafka-topics.sh --bootstrap-server broker1:19092 --list

# the single most useful command in Kafka
kafka-topics.sh --bootstrap-server broker1:19092 --describe --topic orders

# create
kafka-topics.sh --bootstrap-server broker1:19092 --create \
  --topic my-topic --partitions 6 --replication-factor 3 \
  --config min.insync.replicas=2 --config retention.ms=604800000

# grow (never shrink — and this re-hashes keys, see docs/02)
kafka-topics.sh --bootstrap-server broker1:19092 --alter --topic orders --partitions 6

# the health check
kafka-topics.sh --bootstrap-server broker1:19092 --describe --under-replicated-partitions
kafka-topics.sh --bootstrap-server broker1:19092 --describe --unavailable-partitions
```

Reading `--describe` output fluently is a real skill:

```
Topic: orders  Partition: 0  Leader: 1  Replicas: 1,2,3  Isr: 1,2,3
                                   │              │            └─ caught up right now
                                   │              └─ should have a copy; first = preferred leader
                                   └─ serves all reads and writes for this partition
```

`Isr` shorter than `Replicas` → under-replicated. `Leader: none` → offline.

## Consumer groups

```bash
kafka-consumer-groups.sh --bootstrap-server broker1:19092 --list

# lag, per partition, plus who owns what
kafka-consumer-groups.sh --bootstrap-server broker1:19092 --describe --group orders-basic
```

```
GROUP        TOPIC   PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG  CONSUMER-ID  HOST
orders-basic orders  0          150             150             0    consumer-1   /172.18.0.1
orders-basic orders  1          148             160             12   consumer-1   /172.18.0.1
```

`LAG = LOG-END-OFFSET - CURRENT-OFFSET`. A blank `CONSUMER-ID` means the partition is assigned
to nobody — the group is empty or mid-rebalance.

### Resetting offsets

The group must have **no active members** — stop the consumer first, or Kafka refuses.

```bash
# always dry-run first: --dry-run instead of --execute prints what would happen
kafka-consumer-groups.sh --bootstrap-server broker1:19092 --group orders-basic \
  --topic orders --reset-offsets --to-earliest --dry-run

# then, for real
… --reset-offsets --to-earliest    --execute     # replay everything retained
… --reset-offsets --to-latest      --execute     # skip the backlog
… --reset-offsets --to-datetime 2026-08-29T09:00:00.000 --execute
… --reset-offsets --shift-by -100  --execute     # back up 100 records per partition
… --reset-offsets --to-offset 500  --execute     # exact position
```

`--to-datetime` is the one you want during an incident: you know *when* the bad deploy went out,
not which offset it corresponds to.

## Producing and consuming by hand

```bash
kafka-console-consumer.sh --bootstrap-server broker1:19092 --topic orders --from-beginning \
  --property print.key=true --property print.partition=true --property print.offset=true

kafka-console-producer.sh --bootstrap-server broker1:19092 --topic orders \
  --property parse.key=true --property key.separator=:
> EU:{"orderId":"manual-1","region":"EU"}
```

Being able to produce a hand-crafted record — including a malformed one, to test your poison-pill
handling — is worth the two minutes it takes to memorise these flags.

## Offsets and configs

```bash
kafka-get-offsets.sh --bootstrap-server broker1:19092 --topic orders --time earliest
kafka-get-offsets.sh --bootstrap-server broker1:19092 --topic orders --time latest

kafka-configs.sh --bootstrap-server broker1:19092 --entity-type topics --entity-name orders --describe
kafka-configs.sh --bootstrap-server broker1:19092 --entity-type topics --entity-name orders \
  --alter --add-config retention.ms=3600000
```

## KRaft quorum

```bash
kafka-metadata-quorum.sh --bootstrap-server broker1:19092 describe --status
kafka-metadata-quorum.sh --bootstrap-server broker1:19092 describe --replication
```

## Leadership

```bash
# after a broker returns, hand leadership back to the preferred replicas
kafka-leader-election.sh --bootstrap-server broker1:19092 \
  --election-type preferred --all-topic-partitions
```

---

## The metrics that actually matter

If you only watch four things:

| Metric | Why | Alert on |
|---|---|---|
| **Consumer lag** (per group, per partition) | the one number that says "are we keeping up" | sustained growth, or lag approaching `retention.ms` worth of records |
| **Under-replicated partitions** | redundancy lost, one failure from trouble | any value > 0 for more than a minute |
| **Offline partitions** | data unavailable right now | any value > 0, immediately |
| **Active controller count** | should be exactly 1 across the cluster | ≠ 1 |

Second tier, once those are in place: request latency (`p99` produce and fetch), ISR shrink/expand
rate (flapping means a broker is marginal), disk usage per broker, and consumer `rebalance-rate`
(a group that rebalances constantly is a sick group).

This app exposes Kafka client metrics through Actuator:

```bash
curl -s localhost:8080/actuator/metrics | jq '.names[] | select(startswith("kafka"))'
curl -s localhost:8080/actuator/metrics/kafka.consumer.fetch.manager.records.lag.max | jq
```

## A short list of things that go wrong

| Symptom | Usual cause |
|---|---|
| Connects to bootstrap, then fails | `advertised.listeners` gives an address the client can't resolve ([01](01-architecture.md)) |
| `NOT_ENOUGH_REPLICAS` | fewer live in-sync replicas than `min.insync.replicas` — this is Kafka refusing to lose your data |
| Group rebalances constantly | processing exceeds `max.poll.interval.ms`; lower `max.poll.records` |
| Consumer stuck on one record | poison pill; you need `ErrorHandlingDeserializer` ([07](07-errors-retries-dlt.md)) |
| One partition far behind the others | hot key ([02](02-topics-partitions.md)) |
| Extra consumers do nothing | more consumers than partitions ([04](04-consumers.md)) |
| Records "disappeared" | lag exceeded retention — they were deleted before you read them ([08](08-retention-compaction.md)) |
| Transactions "don't work" | consumers are still `read_uncommitted` ([06](06-delivery-semantics.md)) |
| Ordering broke after a resize | adding partitions re-hashes keys ([02](02-topics-partitions.md)) |

---

**Back to:** [README](../README.md) · [LABS](../LABS.md)
