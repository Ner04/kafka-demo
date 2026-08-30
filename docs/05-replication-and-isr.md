# 05 — Replication, partition leaders, ISR and failover

This is the doc to read with `./scripts/chaos.sh` in one terminal and
http://localhost:8080 in a browser.

## Leader and followers

Every partition has **one leader** and zero or more **followers**, each on a different broker.

- **All reads and all writes go to the leader.** Followers exist only to copy from it. (Kafka
  2.4+ can serve *some* reads from a nearby follower for cross-datacenter latency; ignore that
  for now.)
- Followers **fetch** from the leader, just like a consumer does. Replication is not a special
  protocol — it is a consumer loop with privileges.

So replication factor 3 means three copies of the data and **one** broker doing the work for
that partition.

```bash
./scripts/kafka.sh describe orders
```

```
Topic: orders  Partition: 0  Leader: 1  Replicas: 1,2,3  Isr: 1,2,3
Topic: orders  Partition: 1  Leader: 2  Replicas: 2,3,1  Isr: 2,3,1
Topic: orders  Partition: 2  Leader: 3  Replicas: 3,1,2  Isr: 3,1,2
```

Three partitions, three brokers, one leader each — the load is spread. That is not luck: Kafka
assigns replicas round-robin so leadership distributes evenly.

## Preferred leader

The **first** entry in `Replicas` is the **preferred leader**. Kafka tries to keep leadership
there, because that's the assignment that keeps load even.

After a broker comes back from a failure it rejoins as a *follower* — it does not take its
leadership back automatically (unless `auto.leader.rebalance.enable` is on, which it is by
default, and runs periodically). To do it now:

```bash
./scripts/kafka.sh leader-election
```

## ISR — in-sync replicas

The **ISR** is the subset of replicas that has actually caught up with the leader — within
`replica.lag.time.max.ms` (30 seconds by default).

Three facts do all the work:

1. **`acks=all` means "all of the ISR"**, not "all of the replicas". If the ISR has shrunk to
   one, `acks=all` is satisfied by one copy.
2. **Only an ISR member can be elected leader** without losing data. A replica that fell behind
   is missing records; promoting it would silently discard them.
3. **`min.insync.replicas` is the guard.** With `RF=3, minISR=2`, if the ISR drops below 2, the
   leader **rejects** `acks=all` writes with `NOT_ENOUGH_REPLICAS` rather than accepting data it
   cannot protect.

`isr.size() < replicas.size()` is an **under-replicated partition**, and it is the single most
useful alert in Kafka operations: you have lost redundancy but not yet availability. You are one
failure away from trouble, and you found out before the second failure.

The dashboard flags these; so does:

```bash
./scripts/kafka.sh under-replicated
```

## What happens when a broker dies

```bash
curl -s localhost:8080/api/topics | jq '.[] | select(.name=="orders") | .partitions[] | {partition, leaderId, isr}'
./scripts/chaos.sh kill 2
# wait ~10s, then look again
```

In order, within a few seconds:

1. The controller notices broker 2 is gone (its session with the metadata quorum expires).
2. For every partition **led** by broker 2, the controller elects a new leader from that
   partition's ISR and publishes the new metadata.
3. Every partition that had broker 2 as a **follower** drops it from the ISR → those partitions
   are now under-replicated (`Isr: 1,3` against `Replicas: 1,2,3`).
4. Producers and consumers get a `NOT_LEADER_OR_FOLLOWER` error on their in-flight requests,
   refresh metadata, and reconnect to the new leaders — **automatically, with no data loss and
   no application code involved.**

The app keeps working. That's the point of the exercise: with RF 3 and `acks=all`, losing a
broker is a non-event.

Bring it back:

```bash
./scripts/chaos.sh revive 2
```

It rejoins as a follower, fetches everything it missed, and re-enters the ISR when it catches
up. Watch the `isr` column go back to three entries.

## What happens when *two* brokers die

```bash
./scripts/chaos.sh kill-two
curl -XPOST localhost:8080/api/produce/sync            # fails: NOT_ENOUGH_REPLICAS
curl -XPOST 'localhost:8080/api/produce/fire-and-forget?count=5'   # "succeeds", data is gone
```

The first call failing is **correct behaviour**, and it is the clearest demonstration of what
`min.insync.replicas` buys you: Kafka would rather tell you it cannot accept your write than
accept it and lose it. A system that stayed "up" here would be lying.

The second call is what `acks=0` looks like when things are broken: instant success, no data.

```bash
./scripts/chaos.sh revive-all
```

## A slow broker is worse than a dead one

```bash
./scripts/chaos.sh pause 2      # SIGSTOP — the process is frozen, not dead
```

Nothing happens for up to `replica.lag.time.max.ms` (30s). No error, no election — the leader
simply waits, and the follower stops keeping up. Then it is dropped from the ISR and the
partition becomes under-replicated.

This is why ISR is defined by *time behind* rather than by liveness: a broker that is up but
slow is still not a usable replica, and Kafka has to notice that without anyone telling it.

## Unclean leader election

`unclean.leader.election.enable` (default **false**) decides what happens when a partition has
**no** live ISR member:

- **false** — the partition goes offline and stays there until an ISR member returns.
  Availability is sacrificed to protect data.
- **true** — an out-of-sync replica is promoted. The partition comes back immediately, and every
  record the old leader had that this replica hadn't copied is **silently gone**, including
  records that were acknowledged to producers.

Leave it off. Turning it on is a decision to accept silent data loss in exchange for uptime, and
it should be made deliberately, per topic, by someone who can explain the trade.

## Rack awareness

`broker.rack` plus `replica.selector.class` lets Kafka spread a partition's replicas across
racks or availability zones, so one rack failing doesn't take out an entire ISR. Not
demonstrated here (all three brokers are on one laptop), but it is the first thing to configure
in a real multi-AZ deployment.

---

**Next:** [06 — Delivery semantics](06-delivery-semantics.md)
