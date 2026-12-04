#!/usr/bin/env bash
# Stop this checkout's main stack; preserve Kafka/Cassandra volumes and files.
set -Eeuo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
source tools/stack.sh
case "${1:-}" in
  -h|--help) echo 'Usage: ./stop.sh (preserves volumes, checkpoints and source data)'; exit 0 ;;
  '') ;;
  *) echo "Unknown argument: $1" >&2; exit 2 ;;
esac
check_docker
check_ownership
"${COMPOSE[@]}" down --remove-orphans
echo 'Main stack stopped. Kafka/Cassandra volumes, checkpoints and source data retained.'
