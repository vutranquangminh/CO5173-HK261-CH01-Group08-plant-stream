#!/usr/bin/env bash
# Runs a job of the spark-jobs jar (build it first: make build).
# Usage: bash spark/submit.sh <job> [args...]      e.g. bash spark/submit.sh template_job
# Solution B: KEYSPACE=plant_b RUN_MODE=batch bash spark/submit.sh <job>
# DRIVER_MEMORY (1g) is the heap of the job's JVM; in local mode the driver also runs the tasks.
set -euo pipefail

JOB="${1:?usage: submit.sh <job> [args...]}"
shift
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
JAR="$ROOT/spark/target/spark-jobs.jar"
PACKAGES="org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,com.datastax.spark:spark-cassandra-connector_2.12:3.5.1"

[ -f "$JAR" ] || { echo "missing $JAR; run make build" >&2; exit 1; }
SPARK_SUBMIT="spark-submit"
if [ -n "${SPARK_HOME:-}" ] && [ -x "$SPARK_HOME/bin/spark-submit" ]; then
  SPARK_SUBMIT="$SPARK_HOME/bin/spark-submit"
fi

exec "$SPARK_SUBMIT" \
  --master "${SPARK_MASTER:-local[*]}" \
  --driver-memory "${DRIVER_MEMORY:-1g}" \
  --packages "$PACKAGES" \
  --conf spark.sql.extensions=com.datastax.spark.connector.CassandraSparkExtensions \
  --class vn.edu.hcmut.plantstream.spark.Main \
  "$JAR" "$JOB" "$@"
