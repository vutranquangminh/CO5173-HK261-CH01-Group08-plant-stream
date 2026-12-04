#!/usr/bin/env bash
# Shared Compose identity for start.sh and stop.sh. Source from the repository root.
export PLANT_STREAM_PROJECT="${PLANT_STREAM_PROJECT:-plant-stream}"
export COMPOSE_PROJECT_NAME="$PLANT_STREAM_PROJECT"
export BACKEND_PORT="${BACKEND_PORT:-18081}"
COMPOSE=(docker compose -p "$PLANT_STREAM_PROJECT" -f docker-compose.dev.yml -f docker-compose.app.yml --profile jobs --profile demo --profile app)

check_docker() {
  command -v docker >/dev/null || { echo 'Install Docker Engine and Compose v2 first.' >&2; return 1; }
  docker compose version >/dev/null
  docker info >/dev/null
}

check_ownership() {
  local container owner containers checkout
  checkout=$(pwd -W 2>/dev/null || pwd -P)
  containers=$(docker ps -aq --filter "label=com.docker.compose.project=$PLANT_STREAM_PROJECT")
  for container in $containers; do
    owner=$(docker inspect --format '{{index .Config.Labels "com.docker.compose.project.working_dir"}}' "$container")
    owner=${owner//\\//}
    if [[ "$owner" != "$checkout" ]]; then
      echo "Project $PLANT_STREAM_PROJECT belongs to another checkout: $owner" >&2
      echo 'Use its stop.sh, or choose a different PLANT_STREAM_PROJECT for this checkout.' >&2
      return 1
    fi
  done
}
