#!/usr/bin/env bash
# Chạy một job trong spark/jobs.
# Usage: bash spark/submit.sh <job> [args...]      ví dụ: bash spark/submit.sh template_job
# Giải pháp B: KEYSPACE=plant_b RUN_MODE=batch bash spark/submit.sh <job>
set -euo pipefail

JOB="${1:?usage: submit.sh <job> [args...]}"
shift
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
PACKAGES="org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,com.datastax.spark:spark-cassandra-connector_2.12:3.5.1"

export PYTHONPATH="$ROOT/spark${PYTHONPATH:+:$PYTHONPATH}"
SPARK_SUBMIT="spark-submit"
if [ -n "${SPARK_HOME:-}" ] && [ -x "$SPARK_HOME/bin/spark-submit" ]; then
  SPARK_SUBMIT="$SPARK_HOME/bin/spark-submit"
fi

exec "$SPARK_SUBMIT" \
  --master "${SPARK_MASTER:-local[*]}" \
  --packages "$PACKAGES" \
  --conf spark.sql.extensions=com.datastax.spark.connector.CassandraSparkExtensions \
  "$ROOT/spark/jobs/$JOB.py" "$@"
