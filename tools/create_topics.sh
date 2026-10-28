#!/usr/bin/env bash
# Tạo năm topic contract (chạy lại an toàn).
# Usage: bash tools/create_topics.sh [bootstrap]      mặc định localhost:9092
# Trong docker compose service kafka-init gọi script này với kafka:29092.
set -euo pipefail

BOOTSTRAP="${1:-localhost:9092}"
KT="${KAFKA_TOPICS:-/opt/kafka/bin/kafka-topics.sh}"

create() {
  "$KT" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
    --topic "$1" --partitions "$2" --replication-factor 1
}

# sensor-readings key = machine_id: 12 partition cho 12 máy, thứ tự giữ trong từng máy.
create sensor-readings 12
create qc-results 3
create mes-batches 3
create erp-inventory 1
create production-plan 1

"$KT" --bootstrap-server "$BOOTSTRAP" --list
