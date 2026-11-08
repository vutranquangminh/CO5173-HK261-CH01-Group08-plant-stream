#!/usr/bin/env bash
# Batch jobs of the demo stack on a schedule (#1): once at the start, then every hour and every day.
# Runs in the spark image (service demo-batch); each run is one Spark application that runs its jobs one after
# the other (job group). Names not registered in the jar are skipped, so the lists may name jobs not merged yet.
#   ONCE_JOBS     at the start, after INITIAL_DELAY (60 s)       e.g. br3_baseline,br4_maintenance_log
#   HOURLY_JOBS   at the start, then every HOURLY_SECONDS (3600)  e.g. br4_repair_plan and the BR8 forecast
#   DAILY_JOBS    at the start, then every DAILY_SECONDS (86400)  e.g. gold_daily
set -euo pipefail

DIR="$(cd "$(dirname "$0")" && pwd)"
HOURLY_SECONDS="${HOURLY_SECONDS:-3600}"
DAILY_SECONDS="${DAILY_SECONDS:-86400}"

# Comma-joins the non-empty lists given as arguments.
csv() {
  local IFS=,
  echo "$*" | sed 's/,,*/,/g; s/^,//; s/,$//'
}

run() {
  [ -n "$1" ] || return 0
  echo "schedule: $(date -u +%FT%TZ) $1"
  GROUP_JOBS="$1" RUN_MODE=batch bash "$DIR/submit.sh" group || echo "schedule: $1 failed, next run on schedule"
}

# The streaming jobs start first, so the two Spark applications do not resolve the connectors at the same time.
sleep "${INITIAL_DELAY:-60}"
run "$(csv "${ONCE_JOBS:-}" "${HOURLY_JOBS:-}" "${DAILY_JOBS:-}")"
next_hour=$(( $(date +%s) + HOURLY_SECONDS ))
next_day=$(( $(date +%s) + DAILY_SECONDS ))
while true; do
  sleep 30
  now=$(date +%s)
  due=""
  if [ "$now" -ge "$next_hour" ]; then
    due="$(csv "$due" "${HOURLY_JOBS:-}")"
    next_hour=$(( now + HOURLY_SECONDS ))
  fi
  if [ "$now" -ge "$next_day" ]; then
    due="$(csv "$due" "${DAILY_JOBS:-}")"
    next_day=$(( now + DAILY_SECONDS ))
  fi
  run "$due"
done
