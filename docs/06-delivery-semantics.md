# 06 — At-most-once, at-least-once, exactly-once

The three guarantees are not settings. Each one is a **combination** of producer config,
consumer config, and where you put your commit.

## At-most-once

Every record is delivered zero or one times. Losses are possible; duplicates are not.

- Producer: `acks=0` or `acks=1`
- Consumer: commit **before** processing — which is what `enable.auto.commit=true` effectively
  does, since the timer fires during `poll()` for records your code may not have finished.

`AutoCommitConsumer` in this project is this configuration. Its failure mode: poll returns 50
records, the timer commits offset+50, the process dies on record 3, records 3–50 are never
processed and never redelivered.

Legitimate for metrics and telemetry where a gap is cheaper than a delay. Never for anything
someone will reconcile later.

## At-least-once — the default you should want

Every record is delivered one or more times. Duplicates are possible; losses are not.

- Producer: `acks=all` + `enable.idempotence=true`
- Consumer: commit **after** processing

That's every other consumer in this project:

```java
process(record);
ack.acknowledge();
```

**This is the right default for almost everything**, because the remaining problem — duplicates
— is solvable in your own code, cheaply, and without distributed transactions:

- write with a unique key (`INSERT … ON CONFLICT DO NOTHING`, or an upsert),
- keep a table of processed message ids,
- or design the operation so applying it twice is the same as applying it once
  ("set balance to 100" rather than "add 10 to balance").

An idempotent consumer plus at-least-once delivery is simpler, faster and easier to reason about
than exactly-once machinery, and it is what most production systems actually run.

## Exactly-once

Every record takes effect exactly once. This is real in Kafka — with two important limits:

1. It applies to **Kafka-to-Kafka** flows: consume from Kafka, process, produce to Kafka, commit
   the consumed offset, all atomically.
2. It does **not** extend to external systems. If your listener calls a payment API, no Kafka
   transaction can undo that call. The boundary is where Kafka's atomicity stops.

### The write side: transactions

```java
transactionalTemplate.executeInTransaction(ops -> {
    ops.send(Topics.ORDERS, key, order);
    ops.send(Topics.PAYMENTS, key, payment);   // both, or neither
    return true;
});
```

Setting a `transactional.id` registers the producer with a **transaction coordinator**. Records
inside a transaction are appended to their logs immediately, but carry a marker; a commit or
abort marker follows.

The `transactional.id` also does **zombie fencing**: if an old instance with the same id comes
back from a long GC pause and tries to write, the coordinator — which has bumped the epoch —
rejects it.

### The read side: isolation.level

**This is the half everyone forgets.** The producer marks records; it is the *consumer's*
configuration that decides whether the marks are honoured.

- `read_uncommitted` (**the default**) — sees records from aborted transactions, indistinguishable
  from committed ones.
- `read_committed` — skips aborted records, and cannot read past the **last stable offset** (the
  start of the oldest still-open transaction).

A team that turns on transactions and leaves consumers at the default has bought nothing at all.

`ReadCommittedPaymentConsumer` runs both, on the same topic, side by side:

```bash
curl -XPOST 'localhost:8080/api/produce/transactional?fail=true'
# watch the live feed: only [payments-read-uncommitted] reacts
curl -XPOST 'localhost:8080/api/produce/transactional?fail=false'
# now both react
```

### Consequences worth knowing

- A stalled open transaction **blocks** every `read_committed` consumer on that partition, even
  for records written after it by other producers. `transaction.timeout.ms` bounds this.
- Transactions cost latency (extra coordinator round trips) and throughput. Measure before
  reaching for them.
- In Kafka Streams, all of this is one setting: `processing.guarantee=exactly_once_v2`. Streams
  owns both ends of the pipeline, so it can do the whole consume-process-produce-commit cycle
  atomically for you. If you want exactly-once, doing it in Streams is far easier than
  assembling it by hand.

## Choosing

| You are… | Use |
|---|---|
| shipping metrics, logs, clickstream | at-most-once |
| doing almost anything else | at-least-once + an idempotent consumer |
| doing Kafka → transform → Kafka, and duplicates are genuinely unacceptable | exactly-once, ideally via Kafka Streams |
| calling an external API | at-least-once, and make the API call idempotent (an idempotency key) |

---

**Next:** [07 — Errors, retries and dead-letter topics](07-errors-retries-dlt.md)
