#!/usr/bin/env bash
# ---------------------------------------------------------------------------
#  Start the cluster (if needed), wait for it, then run the app.
#
#    ./run.sh              normal
#    ./run.sh --streams    also start the Kafka Streams topology (Lab 09)
#    ./run.sh --no-docker  assume the cluster is already up
# ---------------------------------------------------------------------------
set -euo pipefail
cd "$(dirname "$0")"

COMPOSE="docker compose -f infra/docker-compose.yml"
STREAMS=false
START_DOCKER=true

for arg in "$@"; do
  case "$arg" in
    --streams)   STREAMS=true ;;
    --no-docker) START_DOCKER=false ;;
    -h|--help)   sed -n '2,9p' "$0"; exit 0 ;;
    *) echo "unknown option: $arg" >&2; exit 1 ;;
  esac
done

if [ "$START_DOCKER" = true ]; then
  if ! docker info >/dev/null 2>&1; then
    echo "Docker is not running. Start Docker Desktop and try again." >&2
    exit 1
  fi

  echo "==> starting the 3-broker Kafka cluster"
  $COMPOSE up -d

  echo "==> waiting for all three brokers to report healthy (up to 2 minutes)"
  for i in $(seq 1 60); do
    healthy=$($COMPOSE ps --format json 2>/dev/null | grep -c '"Health":"healthy"' || true)
    if [ "$healthy" -ge 3 ]; then
      echo "    all brokers healthy"
      break
    fi
    printf '.'
    sleep 2
  done
  echo
fi

MVN=mvn
command -v mvn >/dev/null 2>&1 || {
  echo "Maven not found. Install it with:  brew install maven" >&2
  exit 1
}

ARGS=""
if [ "$STREAMS" = true ]; then
  ARGS="--demo.streams.enabled=true"
  echo "==> Kafka Streams topology ENABLED"
fi

echo "==> dashboard will be at   http://localhost:8080"
echo "==> kafka-ui is at         http://localhost:8081"
echo

exec $MVN spring-boot:run -Dspring-boot.run.arguments="$ARGS"
