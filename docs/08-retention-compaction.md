# 08 — Retention, compaction and tombstones

## Reading does not delete

Worth repeating because it's the assumption people carry over from queues and never examine:
consuming a record has **no effect on the record**. It stays exactly where it is, and the only
thing that changed is one number in `__consumer_offsets`.

Records leave a topic for exactly two reasons: **retention** or **compaction**.

## Retention: delete by age or size

`cleanup.policy=delete` (the default):

| Setting | Meaning |
|---|---|
| `retention.ms` | delete segments older than this (default 7 days) |
| `retention.bytes` | delete oldest segments once the partition exceeds this size (default: unlimited) |
| `segment.ms` / `segment.bytes` | how often a new segment file is started |

The detail that surprises people: **retention operates on closed segments, not on individual
records.** A record is only eligible for deletion once the whole segment it lives in has been
closed and has aged out. So with a 1 GB segment size and a low-traffic topic, a record can
outlive `retention.ms` by a long way — nothing is wrong, the segment just hasn't rolled yet.

That's why `short-retention-demo` in this project sets `segment.ms=20000` alongside
`retention.ms=60000`. Without the first, the second appears not to work.

```bash
curl -XPOST 'localhost:8080/api/produce/short-retention?text=hello'
./scripts/kafka.sh offsets short-retention-demo   # earliest = 0
# wait ~90 seconds
./scripts/kafka.sh offsets short-retention-demo   # earliest has moved forward; the record is gone
```

Notice what happened to the offsets: `earliest` moved up, `latest` did not move down. **Deletion
never renumbers anything.** Offsets are positions in a log, not indexes into a collection.

The operational consequence: retention is a **deadline for your consumers**. A group that lags
longer than `retention.ms` doesn't just fall behind — it starts skipping records that were
deleted before it got there, and it will do so silently. This is why unbounded lag growth is an
alert.

## Compaction: keep the latest value per key

`cleanup.policy=compact` changes the rule entirely. Instead of deleting by age, a background
**log cleaner** periodically rewrites each partition, keeping only the **most recent record for
each key** and discarding older ones.

The result is that the topic becomes a durable key-value map that you can rebuild by replaying
from offset 0 — and, crucially, the latest value for every key is guaranteed to still be there
no matter how old it is.

```bash
curl -XPOST 'localhost:8080/api/produce/profile?userId=u1&value=first'
curl -XPOST 'localhost:8080/api/produce/profile?userId=u1&value=second'
curl -XPOST 'localhost:8080/api/produce/profile?userId=u1&value=third'
curl -s localhost:8080/api/materialized-profiles | jq       # u1 -> third
```

`CompactedProfileConsumer` maintains that map in memory purely by consuming the log — which is
exactly the pattern behind every "cache warmed from Kafka" you'll meet.

Compaction runs on a background thread and is not immediate. Watch the record count drop:

```bash
for i in $(seq 1 30); do curl -sXPOST "localhost:8080/api/produce/profile?userId=u1&value=v$i" >/dev/null; done
curl -s localhost:8080/api/topics/user-profiles-compacted | jq '.totalRecords'
# wait a minute or two
curl -s localhost:8080/api/topics/user-profiles-compacted | jq '.totalRecords'   # smaller
```

The knobs that control when it fires (all set on this topic in `KafkaTopicsConfig`):
`min.cleanable.dirty.ratio`, `segment.ms`, `max.compaction.lag.ms`. The **active** segment is
never compacted, which is another reason a small `segment.ms` is needed to see anything happen
quickly.

### Tombstones

A record with a **`null` value** on a compacted topic means "this key is deleted". The cleaner
removes the key entirely, and keeps the tombstone itself for `delete.retention.ms` so that
consumers which are behind still see the deletion before it vanishes.

```bash
curl -XPOST 'localhost:8080/api/produce/profile/delete?userId=u1'
curl -s localhost:8080/api/materialized-profiles | jq     # u1 is gone
```

**Handling tombstones is the most commonly missed part of consuming a compacted topic.** Note
the signature in `CompactedProfileConsumer`: it takes the raw `ConsumerRecord`, not
`@Payload String`, because a `@Payload` parameter cannot be null and Spring would reject the
record before you ever saw it.

### Compaction is not deduplication

It does not remove duplicate *values*, and it makes no promise about *when* older versions
disappear. A consumer replaying a compacted topic can absolutely see several versions of the
same key. Design for that.

## Both at once

`cleanup.policy=compact,delete` keeps the latest value per key **and** enforces a time limit.
Useful for a changelog you want as a snapshot but don't want to keep forever.

## Where you'll meet compaction in the wild

- `__consumer_offsets` — Kafka's own storage for every group's position.
- Kafka Streams **changelog topics** — how a state store survives a crash
  ([09 — Streams](09-streams.md)).
- Any "current state" topic: user profiles, feature flags, configuration, price lists.

Once you see that offsets are just records in a compacted topic, the whole system stops looking
like several different mechanisms and starts looking like one idea used repeatedly.

---

**Next:** [09 — Kafka Streams](09-streams.md)
