#!/usr/bin/env bash
# Correctness check (#7) of solution A (stream) or B (scheduled batch), with a restart in the middle.
# Usage: bash eval/correctness.sh [A|B]          from the repo root, Docker running
#
#   1. make up; the simulator publishes the first half of SCENARIO in fast mode (manifest-1.json)
#   2. A: br1_oee and br2_stop_alerts run as streams and are killed (SIGKILL, no clean shutdown)
#      B: each runs once in batch mode (one scheduled run)
#   3. the simulator publishes the second half while the jobs are down (manifest-2.json)
#   4. both jobs restart from their checkpoints and drain what is left (batch mode)
#   5. raw_to_parquet copies the topics to Parquet; correctness_check compares manifests, Parquet, oracle and
#      Cassandra and writes eval/results/correctness-<A|B>-<run>.csv
#
# Needs the simulator (#3) and the BR1/BR2 jobs (#5, #6). Variables: SCENARIO (production), HALF (300 s per half),
# STREAM_SECONDS (90 s before the kill).
set -euo pipefail

SOLUTION="${1:-A}"
case "$SOLUTION" in
  A) KEYSPACE=plant ;;
  B) KEYSPACE=plant_b ;;
  *) echo "usage: $0 [A|B]" >&2; exit 2 ;;
esac
SCENARIO="${SCENARIO:-production}"
HALF="${HALF:-300}"
STREAM_SECONDS="${STREAM_SECONDS:-90}"
COMPOSE="docker compose -f docker-compose.dev.yml"
EVAL=data/eval/current
JOBS=(br1_oee br2_stop_alerts)

step() { printf '\n== %s\n' "$*"; }

publish() {
  step "publish half $1: $SCENARIO, $HALF s, fast"
  $COMPOSE run --rm simulator --scenario "simulator/scenarios/$SCENARIO.yaml" --fast --seconds "$HALF" \
    --manifest "$EVAL/manifest-$1.json"
}

batch() {
  step "$1 batch ($2)"
  $COMPOSE run --rm -e RUN_MODE=batch -e KEYSPACE="$2" spark "$1"
}

stream_then_kill() {
  local name="ps-eval-$1"
  step "$1 stream ($KEYSPACE), killed after $STREAM_SECONDS s"
  docker rm -f "$name" >/dev/null 2>&1 || true
  $COMPOSE run -d --name "$name" -e RUN_MODE=stream -e KEYSPACE="$KEYSPACE" spark "$1" >/dev/null
  sleep "$STREAM_SECONDS"
  docker kill "$name" >/dev/null
  docker rm "$name" >/dev/null
}

rm -rf "$EVAL"
mkdir -p "$EVAL"
make build
make up

publish 1
for job in "${JOBS[@]}"; do
  if [ "$SOLUTION" = A ]; then stream_then_kill "$job"; else batch "$job" "$KEYSPACE"; fi
done
publish 2
for job in "${JOBS[@]}"; do
  batch "$job" "$KEYSPACE"
done

# One Bronze copy for both solutions: its checkpoint lives under the plant keyspace.
batch raw_to_parquet plant
step "correctness_check ($KEYSPACE)"
$COMPOSE run --rm -e RUN_MODE=batch -e KEYSPACE="$KEYSPACE" spark correctness_check
