#!/usr/bin/env bash
# ---------------------------------------------------------------------------
#  A thin wrapper around Kafka's own CLI tools, which live inside the broker
#  containers. Learn these — every Kafka job interview and every production
#  incident goes through them.
#
#    ./scripts/kafka.sh topics                      list topics
#    ./scripts/kafka.sh describe orders             partitions, leader, replicas, ISR
#    ./scripts/kafka.sh describe-all                every topic
#    ./scripts/kafka.sh create my-topic 6 3         name, partitions, replication factor
#    ./scripts/kafka.sh add-partitions orders 6     grow a topic (never shrink)
#    ./scripts/kafka.sh groups                      list consumer groups
#    ./scripts/kafka.sh lag orders-basic            per-partition lag for one group
#    ./scripts/kafka.sh reset-offsets orders-basic orders earliest
#    ./scripts/kafka.sh consume orders              tail a topic (ctrl-c to stop)
#    ./scripts/kafka.sh consume-from-start orders
#    ./scripts/kafka.sh produce orders              type messages, ctrl-d to finish
#    ./scripts/kafka.sh offsets orders              earliest/latest offset per partition
#    ./scripts/kafka.sh configs orders              effective topic configuration
#    ./scripts/kafka.sh quorum                      the KRaft metadata quorum
#    ./scripts/kafka.sh under-replicated            partitions missing a replica
#    ./scripts/kafka.sh raw <args...>               anything else, e.g. raw kafka-topics.sh --help
# ---------------------------------------------------------------------------
set -euo pipefail

BROKER_CONTAINER="${KAFKA_CONTAINER:-kafka-broker1}"
BOOTSTRAP="broker1:19092,broker2:19092,broker3:19092"
BIN=/opt/kafka/bin

k()  { local tool="$1"; shift; docker exec -i  "$BROKER_CONTAINER" "$BIN/$tool" "$@"; }
kt() { local tool="$1"; shift; docker exec -it "$BROKER_CONTAINER" "$BIN/$tool" "$@"; }

cmd="${1:-help}"; shift || true

case "$cmd" in
  topics)
    k kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --list
    ;;
  describe)
    k kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --describe --topic "$1"
    ;;
  describe-all)
    k kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --describe
    ;;
  create)
    k kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --create \
      --topic "$1" --partitions "${2:-3}" --replication-factor "${3:-3}"
    ;;
  add-partitions)
    echo "note: existing keys will be re-hashed onto the new layout — per-key ordering"
    echo "      is broken across this boundary. This cannot be undone."
    k kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --alter --topic "$1" --partitions "$2"
    ;;
  delete)
    k kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --delete --topic "$1"
    ;;
  groups)
    k kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP" --list
    ;;
  lag)
    k kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP" --describe --group "$1"
    ;;
  lag-all)
    k kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP" --describe --all-groups
    ;;
  reset-offsets)
    # The group must have NO active members, or Kafka refuses. Stop the consumer first.
    k kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP" \
      --group "$1" --topic "$2" --reset-offsets --to-"${3:-earliest}" --execute
    ;;
  consume)
    kt kafka-console-consumer.sh --bootstrap-server "$BOOTSTRAP" --topic "$1" \
      --property print.key=true --property print.partition=true \
      --property print.offset=true --property key.separator=" | "
    ;;
  consume-from-start)
    kt kafka-console-consumer.sh --bootstrap-server "$BOOTSTRAP" --topic "$1" --from-beginning \
      --property print.key=true --property print.partition=true \
      --property print.offset=true --property key.separator=" | "
    ;;
  produce)
    kt kafka-console-producer.sh --bootstrap-server "$BOOTSTRAP" --topic "$1" \
      --property parse.key=true --property key.separator=":"
    ;;
  offsets)
    echo "--- earliest ---"
    k kafka-get-offsets.sh --bootstrap-server "$BOOTSTRAP" --topic "$1" --time earliest
    echo "--- latest ---"
    k kafka-get-offsets.sh --bootstrap-server "$BOOTSTRAP" --topic "$1" --time latest
    ;;
  configs)
    k kafka-configs.sh --bootstrap-server "$BOOTSTRAP" --entity-type topics --entity-name "$1" --describe
    ;;
  set-config)
    k kafka-configs.sh --bootstrap-server "$BOOTSTRAP" --entity-type topics \
      --entity-name "$1" --alter --add-config "$2"
    ;;
  quorum)
    k kafka-metadata-quorum.sh --bootstrap-server "$BOOTSTRAP" describe --status
    ;;
  replication)
    k kafka-metadata-quorum.sh --bootstrap-server "$BOOTSTRAP" describe --replication
    ;;
  under-replicated)
    k kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --describe --under-replicated-partitions
    echo "(no output above = every partition has a full ISR)"
    ;;
  leader-election)
    # Hand leadership back to the preferred (first) replica after a broker returns.
    k kafka-leader-election.sh --bootstrap-server "$BOOTSTRAP" --election-type preferred --all-topic-partitions
    ;;
  raw)
    kt "$@"
    ;;
  help|*)
    sed -n '2,25p' "$0"
    ;;
esac
