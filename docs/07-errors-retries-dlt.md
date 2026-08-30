# 07 — Errors, retries, poison pills and dead-letter topics

Code: `consumer/UnreliableOrderConsumer.java`, `config/KafkaConsumerConfig.java`

## Why "retry later" is hard in Kafka

A partition is a strictly ordered log read by exactly one consumer in the group. There is no way
to take one record out, put it aside, and carry on — the position is a single number.

So if you sit in a `catch` block sleeping and retrying record 100, records 101, 102, 103… are
not being processed either. That is **head-of-line blocking**. And if you retry long enough, you
blow `max.poll.interval.ms`, get evicted from the group, your partitions move to another
consumer, which hits the same record and does the same thing.

This is why Kafka has no built-in "retry in 5 minutes". A queue can do that because it has no
ordering to preserve.

## Blocking retries: fine, in small doses

```java
factory.setCommonErrorHandler(new DefaultErrorHandler(new FixedBackOff(1_000L, 2L)));
```

Retry in-memory twice, 1 second apart, then log and move on. This is the default container
factory in this project, and it's the right tool for **transient** failures — a connection
blip, a brief lock contention — where a second attempt genuinely helps and the total stall is
milliseconds.

It is the wrong tool for anything that might fail for minutes.

## Non-blocking retries: `@RetryableTopic`

Spring's answer is to **move** the record rather than hold it:

```
unreliable-orders                  attempt 1 — fails
   → unreliable-orders-retry-0     attempt 2, after ~2s
   → unreliable-orders-retry-1     attempt 3, after ~4s
   → unreliable-orders-retry-2     attempt 4, after ~8s
   → unreliable-orders-dlt         give up
```

Each retry topic is a **real topic** with its own consumer. The delay is achieved by pausing
that consumer, not by sleeping in your listener. The main partition is never blocked, because
the record is no longer on it.

```java
@RetryableTopic(
    attempts = "4",
    backoff = @Backoff(delay = 2000, multiplier = 2.0, maxDelay = 10000),
    topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_INDEX_VALUE,
    dltTopicSuffix = "-dlt",
    exclude = { DeserializationException.class, MessageConversionException.class })
@KafkaListener(topics = Topics.UNRELIABLE, groupId = "orders-unreliable")
public void onMessage(ConsumerRecord<String, String> record, ...) { … }
```

Try it:

```bash
curl -XPOST 'localhost:8080/api/consumers/unreliable/fail-every?always=true'
curl -XPOST 'localhost:8080/api/produce/unreliable?count=3'
./scripts/kafka.sh topics | grep unreliable      # the retry topics now exist
./scripts/kafka.sh consume-from-start unreliable-orders-dlt
```

### The cost, stated plainly

**Ordering is lost for retried records.** Record 100 comes back after 101 has already been
processed. If you need strict per-key ordering, retry topics are the wrong tool and you must
block — and accept the stall — instead. There is no configuration that gives you both.

### `exclude`

Some failures can never succeed on a retry. A record that fails to deserialize will fail to
deserialize four more times. Listing those exception types in `exclude` sends them straight to
the DLT and saves three pointless hops.

## The poison pill

A **poison pill** is a record your consumer cannot get past. The nastiest kind fails
*before your listener is ever called* — during deserialization — so no error handler you wrote
in the listener can see it. The offset never advances. The consumer retries the same record
forever, at full speed, filling your logs.

The fix is `ErrorHandlingDeserializer`, which wraps the real one:

```java
props.put(VALUE_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
props.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, JsonDeserializer.class.getName());
```

Now a deserialization failure becomes a normal exception your error handler can route to a DLT,
instead of an infinite loop. `orderConsumerFactory` in `KafkaConsumerConfig` sets this up.

Produce a poison pill by hand and watch it get handled rather than looping:

```bash
./scripts/kafka.sh produce orders
> bad-key:this is not json at all
```

## Dead-letter topics

The end of the line: a record that exhausted every attempt is published to a DLT with its full
history in headers.

```java
@DltHandler
public void handleDlt(ConsumerRecord<String, String> record,
                      @Header(KafkaHeaders.DLT_ORIGINAL_TOPIC) byte[] originalTopic,
                      @Header(KafkaHeaders.DLT_EXCEPTION_MESSAGE) String message) { … }
```

Headers the recoverer adds:

| Header | Contents |
|---|---|
| `kafka_dlt-original-topic` | where it came from |
| `kafka_dlt-original-partition` | and which partition |
| `kafka_dlt-original-offset` | and which offset |
| `kafka_dlt-original-timestamp` | when it was produced |
| `kafka_dlt-exception-fqcn` | the exception class |
| `kafka_dlt-exception-message` | the message |
| `kafka_dlt-exception-stacktrace` | the stack trace |

The important property: **nothing has been lost.** The record is still in Kafka, on a durable
replicated topic, with enough context to understand and replay it. A DLT is a parking space, not
a bin.

### Replaying a DLT

The whole point is that you can. After fixing the bug:

```bash
./scripts/kafka.sh consume-from-start unreliable-orders-dlt   # look first
# then, in production, a small app that consumes the DLT and re-produces to the original topic
```

Always inspect before replaying. A DLT full of records that fail for the *same* reason will just
fill it up again.

### Operational advice

- **Alert on DLT depth, not on DLT existence.** Steady-state zero, any growth is a page.
- **One DLT per consumer group**, not per topic. Two groups reading the same topic fail for
  different reasons.
- **Never let the DLT itself have a listener that can fail.** That's how you get a DLT for
  your DLT.

---

**Next:** [08 — Retention and compaction](08-retention-compaction.md)
