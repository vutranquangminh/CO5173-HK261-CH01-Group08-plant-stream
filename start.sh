#!/usr/bin/env bash
# Build and run the project's Java simulator, Spark jobs and web application.
set -Eeuo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
source tools/stack.sh
NO_BUILD=0
CHECK_ONLY=0
while (($#)); do
  case "$1" in
    --no-build) NO_BUILD=1 ;;
    --check) CHECK_ONLY=1 ;;
    -h|--help)
      echo 'Usage: ./start.sh [--no-build] [--check]'
      echo 'Requires Bash and Docker Engine with Compose v2 (Linux or WSL2).'
      echo 'App: http://localhost:8088 ; stop: ./stop.sh'
      exit 0 ;;
    *) echo "Unknown argument: $1" >&2; exit 2 ;;
  esac
  shift
done
check_docker
"${COMPOSE[@]}" config -q
check_ownership
if ((CHECK_ONLY)); then echo 'Docker and application Compose configuration are available.'; exit 0; fi

# Never rebuild JARs underneath running Spark processes or start duplicate producers.
running=$("${COMPOSE[@]}" ps --status running --services)
if [[ -n "$running" ]]; then
  echo 'This stack is already running (possibly a partial startup). Use ./stop.sh before starting again.' >&2
  exit 1
fi
trap 'echo "Startup failed. Inspect Compose logs, then run ./stop.sh before retrying." >&2' ERR
if ((!NO_BUILD)); then
  "${COMPOSE[@]}" run --rm --no-deps maven -pl simulator,spark -am -DskipTests package
  "${COMPOSE[@]}" build backend frontend
else
  for jar in simulator/target/plant-stream-simulator.jar spark/target/spark-jobs.jar; do
    [[ -f "$jar" ]] || { echo "Missing $jar; run ./start.sh without --no-build." >&2; exit 1; }
  done
fi
"${COMPOSE[@]}" up -d --wait kafka cassandra
"${COMPOSE[@]}" run --rm kafka-init
"${COMPOSE[@]}" run --rm cassandra-init

# BR3 loads its baseline when its query starts. Collect normal Java simulator
# input first, persist Bronze, then prepare both keyspaces before live processing.
echo 'Collecting 90 seconds of normal input with the Java simulator for BR3 baseline.'
"${COMPOSE[@]}" run --rm --no-deps simulator --scenario simulator/scenarios/normal.yaml --seconds 90
"${COMPOSE[@]}" run --rm --no-deps -e RUN_MODE=batch spark raw_to_parquet
bootstrap_jobs=br3_baseline
if [[ -n "${MAINT_PATH:-}" ]]; then bootstrap_jobs+=,br4_maintenance_log; fi
for keyspace in plant plant_b; do
  "${COMPOSE[@]}" run --rm --no-deps -e RUN_MODE=batch -e "KEYSPACE=$keyspace" \
    -e "GROUP_JOBS=$bootstrap_jobs" spark group
done
"${COMPOSE[@]}" up -d --no-build --wait backend frontend
"${COMPOSE[@]}" up -d --no-build demo-sim demo-streams demo-batch demo-batch-b
echo 'Application: http://localhost:8088 ; Spark: http://localhost:4041'
echo 'Java simulator -> Kafka -> Spark A/B -> Cassandra -> Spring -> Angular.'
echo 'Results arrive asynchronously. BR8 requires seven complete days of input history.'
echo 'Inspect: docker compose logs ; stop and retain data: ./stop.sh'
