#!/usr/bin/env bash
# Stop this Linux demo and its compose stack; retain volumes, checkpoints and history.
set -Eeuo pipefail
PROJECT_ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
cd "$PROJECT_ROOT"
export PLANT_STREAM_PROJECT="${PLANT_STREAM_PROJECT:-plant-stream}"
export BACKEND_PORT="${BACKEND_PORT:-18081}"
case "${1:-}" in
  -h|--help) echo 'Usage: ./stop.sh (preserves all data volumes and local run history)'; exit 0 ;;
  '') ;;
  *) echo "Unknown argument: $1" >&2; exit 2 ;;
esac
PYTHON=.venv-demo/bin/python
if [[ ! -x "$PYTHON" ]]; then PYTHON=python3; fi
if [[ -f data/live-demo/current.json ]]; then
  "$PYTHON" tools/live_demo/demo.py stop
fi
docker compose -p "${PLANT_STREAM_PROJECT}-tools" -f tools/live_demo/observability.compose.yml down
docker compose -p "$PLANT_STREAM_PROJECT" -f docker-compose.dev.yml -f docker-compose.app.yml -f tools/live_demo/app.override.yml --profile app down
echo 'Demo stopped. Cassandra/Kafka volumes and data/live-demo history have been retained.'
