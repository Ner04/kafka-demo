#!/usr/bin/env bash
# ---------------------------------------------------------------------------
#  Break things on purpose. This is where the concepts stop being abstract.
#
#    ./scripts/chaos.sh kill 2         stop broker 2  -> leader election, ISR shrinks
#    ./scripts/chaos.sh revive 2       start it again -> ISR re-expands
#    ./scripts/chaos.sh kill-two       stop brokers 2 and 3 -> acks=all writes FAIL
#    ./scripts/chaos.sh revive-all
#    ./scripts/chaos.sh pause 2        freeze the process (a GC pause, roughly)
#    ./scripts/chaos.sh unpause 2
#    ./scripts/chaos.sh status
#
#  Run alongside the dashboard at http://localhost:8080 and watch the
#  leader / ISR columns move.
# ---------------------------------------------------------------------------
set -euo pipefail

c() { echo "kafka-broker$1"; }

case "${1:-status}" in
  kill)
    echo "==> stopping broker ${2:?which broker? 1, 2 or 3}"
    docker stop "$(c "$2")"
    echo
    echo "Watch for, within ~10 seconds:"
    echo "  * every partition this broker LED gets a new leader, chosen from its ISR"
    echo "  * every partition it merely replicated becomes UNDER-REPLICATED (ISR of 2, not 3)"
    echo "  * producers and consumers carry on — one broker down is a non-event with RF 3"
    ;;
  revive)
    echo "==> starting broker ${2:?which broker?}"
    docker start "$(c "$2")"
    echo "It will catch up from the current leaders and rejoin each ISR."
    echo "Leadership does NOT come back automatically; to rebalance it:"
    echo "  ./scripts/kafka.sh leader-election"
    ;;
  kill-two)
    echo "==> stopping brokers 2 and 3 — this takes the cluster below min.insync.replicas"
    docker stop kafka-broker2 kafka-broker3
    echo
    echo "Now try:  curl -XPOST localhost:8080/api/produce/sync"
    echo "It should FAIL with NOT_ENOUGH_REPLICAS. That is the system working correctly:"
    echo "with acks=all and min.insync.replicas=2, Kafka refuses a write it cannot make"
    echo "durable rather than accepting it and losing it later."
    echo
    echo "Meanwhile:  curl -XPOST 'localhost:8080/api/produce/fire-and-forget?count=5'"
    echo "...succeeds instantly, and the records are simply gone. That is acks=0."
    ;;
  revive-all)
    docker start kafka-broker1 kafka-broker2 kafka-broker3
    ;;
  pause)
    echo "==> SIGSTOPping broker ${2:?which broker?} — the process is frozen, not dead."
    docker pause "$(c "$2")"
    echo "The other brokers won't notice for replica.lag.time.max.ms (30s by default),"
    echo "then they will drop it from the ISR. Nothing announces it; it just stops keeping up."
    ;;
  unpause)
    docker unpause "$(c "${2:?which broker?}")"
    ;;
  status)
    docker ps --filter "name=kafka-" --format "table {{.Names}}\t{{.Status}}"
    ;;
  *)
    sed -n '2,17p' "$0"
    ;;
esac
