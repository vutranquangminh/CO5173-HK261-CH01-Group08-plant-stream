#!/usr/bin/env bash
# Creates the five contract topics (safe to re-run).
# Usage: bash tools/create_topics.sh [bootstrap]      default localhost:9092
# In docker compose, the kafka-init service calls this with kafka:29092.
set -euo pipefail

BOOTSTRAP="${1:-localhost:9092}"
KT="${KAFKA_TOPICS:-/opt/kafka/bin/kafka-topics.sh}"

create() {
  "$KT" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
    --topic "$1" --partitions "$2" --replication-factor 1
}

# sensor-readings is keyed by machine_id: 12 partitions for 12 machines, ordered per machine.
create sensor-readings 12
create qc-results 3
create mes-batches 3
create erp-inventory 1
create production-plan 1

"$KT" --bootstrap-server "$BOOTSTRAP" --list
