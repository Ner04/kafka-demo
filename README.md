# kafka-demo

A hands-on tour of Apache Kafka, built to be *watched* rather than read.

Three real brokers in Docker, a Spring Boot app that exercises every part of the client API, and
a live dashboard that shows you the thing you just changed — which broker leads which partition,
which consumer owns what, how far behind each group is, and what happens to all of it when you
kill a broker.

```
docker compose -f infra/docker-compose.yml up -d      # 3 brokers, KRaft, ~30s to healthy
mvn spring-boot:run                                    # or ./run.sh, which does both
open http://localhost:8080                             # the dashboard
```

Then go to **[LABS.md](LABS.md)** and start with Lab 01. The labs are the point; the code is the
apparatus.

---

## What you need

| | |
|---|---|
| **Java 21** | `java -version`. If it's missing: `brew install openjdk@21` |
| **Maven** | `mvn -v`. If it's missing: `brew install maven` |
| **Docker Desktop** | running, with ~3 GB free for the brokers |

Three brokers is not gratuitous. With one broker there is no replication, no ISR, no leader
election and no failover — which is to say, most of what makes Kafka interesting is invisible.

---

## What's running

| URL | What |
|---|---|
| http://localhost:8080 | This project's dashboard — cluster, partitions, leaders, ISR, lag, live feed |
| http://localhost:8081 | kafka-ui — a general-purpose browser for topics and messages |
| localhost:9092, 9094, 9096 | the three brokers, from your Mac |

---

## The concept map

Every idea below has a doc that explains it and code you can run to watch it happen.

| Concept | Read | Run |
|---|---|---|
| Broker, cluster, controller, KRaft | [docs/01-architecture.md](docs/01-architecture.md) | `GET /api/cluster` |
| Topic, partition, offset, keys | [docs/02-topics-partitions.md](docs/02-topics-partitions.md) | `config/KafkaTopicsConfig.java` |
| Producers: acks, batching, partitioners | [docs/03-producers.md](docs/03-producers.md) | `producer/OrderProducer.java` |
| Consumers: groups, offsets, rebalancing | [docs/04-consumers.md](docs/04-consumers.md) | `consumer/` |
| Replication, leaders, ISR, failover | [docs/05-replication-and-isr.md](docs/05-replication-and-isr.md) | `./scripts/chaos.sh kill 2` |
| At-most / at-least / exactly-once | [docs/06-delivery-semantics.md](docs/06-delivery-semantics.md) | `POST /api/produce/transactional` |
| Retries, DLT, poison pills | [docs/07-errors-retries-dlt.md](docs/07-errors-retries-dlt.md) | `consumer/UnreliableOrderConsumer.java` |
| Retention, compaction, tombstones | [docs/08-retention-compaction.md](docs/08-retention-compaction.md) | `POST /api/produce/profile` |
| Kafka Streams, state stores | [docs/09-streams.md](docs/09-streams.md) | `./run.sh --streams` |
| The CLI you'll actually use | [docs/10-operations.md](docs/10-operations.md) | `./scripts/kafka.sh help` |

---

## Layout

```
infra/docker-compose.yml     3 KRaft brokers + kafka-ui. Read the comments; the
                             dual-listener setup is the #1 Kafka-in-Docker gotcha.

src/main/java/com/learning/kafkademo/
  config/     Topics.java             every topic, one place
              KafkaTopicsConfig.java  partitions, RF, min.insync.replicas, compaction
              KafkaProducerConfig.java  5 producers: acks=0 / acks=1 / safe / custom / transactional
              KafkaConsumerConfig.java  8 listener containers, one per behaviour

  producer/   OrderProducer.java      every way to send: sync, async, keyed, headers,
                                      explicit partition, tombstone, transactional
  partition/  RegionPartitioner.java  custom routing, and why resizing a topic hurts

  consumer/   BasicOrderConsumer          the one to read first
              TypedOrderConsumer          JSON -> record, poison-pill handling
              ConcurrentOrderConsumer     3 threads, live rebalance commentary
              BatchOrderConsumer          List<ConsumerRecord> per poll
              AutoCommitConsumer          at-most-once, shown so you can recognise it
              ReadCommittedPaymentConsumer  read_committed vs read_uncommitted, side by side
              UnreliableOrderConsumer     @RetryableTopic + @DltHandler
              SeekableConsumer            replay: to offset, to timestamp, to the beginning
              SlowConsumer                for watching lag grow
              CompactedProfileConsumer    a compacted topic as a materialized view

  admin/      ClusterInspectService   AdminClient: brokers, leaders, ISR, groups, lag
  streams/    WordCountTopology       stateful processing + interactive queries
  web/        REST endpoints + the dashboard's API
  util/       the SSE event bus behind the live feed

scripts/kafka.sh    wrapper for Kafka's own CLI, inside the containers
scripts/chaos.sh    kill / pause / revive brokers on demand
```

---

## The API, in one screen

```bash
# look at the cluster
curl -s localhost:8080/api/cluster  | jq
curl -s localhost:8080/api/topics   | jq '.[] | {name, partitions: .partitions[] | {partition, leaderId, isr}}'
curl -s localhost:8080/api/groups   | jq '.[] | {groupId, state, totalLag}'

# produce
curl -XPOST 'localhost:8080/api/produce/async?count=50'
curl -XPOST 'localhost:8080/api/produce/keyed?key=EU&count=5'      # all land on one partition
curl -XPOST 'localhost:8080/api/produce/unkeyed?count=5'           # these scatter
curl -XPOST 'localhost:8080/api/produce/transactional?fail=true'   # aborted transaction

# drive consumers
curl -s   localhost:8080/api/consumers | jq
curl -XPOST localhost:8080/api/consumers/concurrent-orders/start   # triggers a rebalance
curl -XPOST localhost:8080/api/consumers/basic-orders/pause        # no rebalance
curl -XPOST localhost:8080/api/consumers/seek/beginning            # replay from offset 0
curl -XPOST 'localhost:8080/api/consumers/seek/timestamp?minutesAgo=10'
```

---

## Tests

```bash
mvn test                      # unit tests only — no Docker needed
mvn test -Dkafka.it=true      # also runs LiveClusterTest against the real cluster
```

`LiveClusterTest` asserts the things worth internalising: three brokers, one controller, every
partition led by exactly one of them, a full ISR when healthy, and the same key always landing
on the same partition.

---

## A note on versions

Pinned to Spring Boot 3.5.6 (which brings spring-kafka 3.3.x and kafka-clients 3.9.x) against
`apache/kafka:3.9.0`. If your first `mvn` run can't resolve that Boot version, bump the
`<version>` in `pom.xml` to any current 3.5.x — nothing here depends on the patch level.

---

## If something doesn't work

**`up -d` sits for ~4 minutes and then says a container is unhealthy.** That timing is the
healthcheck exhausting its retries, which means the containers are *running* — the probe is what
failed. Confirm with `docker ps` (they'll say `unhealthy`, not `restarting`) and then
`docker exec kafka-broker1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker1:19092 --list`.
If that works, the broker is fine. The usual cause is a listener bound to a hostname rather than
`0.0.0.0`, so nothing is listening on loopback inside the container — see the long comment at the
top of `infra/docker-compose.yml`.

**The dashboard says it can't reach the cluster.** `docker compose -f infra/docker-compose.yml ps`
— all three brokers should say `healthy`, which takes ~40 seconds from a cold start. If one is
genuinely restarting, `docker compose -f infra/docker-compose.yml logs broker2`.

**`NOT_ENOUGH_REPLICAS` on every send.** Fewer than two brokers are alive, and `acks=all` +
`min.insync.replicas=2` is correctly refusing to accept a write it cannot make durable. This is
the system working. `./scripts/chaos.sh revive-all`.

**A consumer group is stuck in `PreparingRebalance`.** Something joined and never finished
joining — usually a listener that throws during startup. Check the app log.

**Everything is weird after you changed partition counts.** Topics are only created if they
don't exist; changing `partitions(...)` in `KafkaTopicsConfig` does nothing to a topic that is
already there. Start clean: `docker compose -f infra/docker-compose.yml down`.
