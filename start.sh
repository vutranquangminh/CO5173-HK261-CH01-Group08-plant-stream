#!/usr/bin/env bash
# Linux: build and start Python -> Kafka -> Java Spark -> Cassandra -> Spring SSE -> Angular.
set -Eeuo pipefail
PROJECT_ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
cd "$PROJECT_ROOT"
export PLANT_STREAM_PROJECT="${PLANT_STREAM_PROJECT:-plant-stream}"
export BACKEND_PORT="${BACKEND_PORT:-18081}"
NO_BUILD=0
WITH_TOOLS=1
CHECK_ONLY=0
while (($#)); do
  case "$1" in
    --no-build) NO_BUILD=1 ;;
    --no-tools) WITH_TOOLS=0 ;;
    --check) CHECK_ONLY=1 ;;
    -h|--help)
      echo 'Usage: ./start.sh [--no-build] [--no-tools] [--check]'
      echo 'Requires Linux, Docker Engine with Compose v2, Python 3.10+ and python3-venv.'
      echo 'Monitor: http://localhost:4310/?view=walkthrough ; app: http://localhost:8088'
      exit 0 ;;
    *) echo "Unknown argument: $1" >&2; exit 2 ;;
  esac
  shift
done
command -v docker >/dev/null || { echo 'Install Docker Engine and its Compose plugin first.' >&2; exit 1; }
command -v python3 >/dev/null || { echo 'Install Python 3 and python3-venv first.' >&2; exit 1; }
python3 -c 'import sys; assert sys.version_info >= (3,10), "Python 3.10+ required"'
docker compose version >/dev/null
docker info >/dev/null
COMPOSE=(docker compose -p "$PLANT_STREAM_PROJECT" -f docker-compose.dev.yml -f docker-compose.app.yml -f tools/live_demo/app.override.yml --profile app)
"${COMPOSE[@]}" config -q
if ((CHECK_ONLY)); then echo 'Docker, Compose, Python and compose configuration are available.'; exit 0; fi

# Return early only for this checkout's already-running demo.
if python3 - "$PROJECT_ROOT" <<'PY'
import json,sys,urllib.request
from pathlib import Path
try:
    with urllib.request.urlopen('http://127.0.0.1:4310/api/state',timeout=2) as response: state=json.load(response)
except OSError: sys.exit(1)
if state.get('scope')=='BR1–BR8' and Path(state.get('source','')).resolve()==Path(sys.argv[1]).resolve():
    print('Demo already active: http://localhost:4310/?view=walkthrough');sys.exit(0)
sys.exit(1)
PY
then exit 0; fi
python3 - <<'PY'
import socket
with socket.socket() as check:
    check.bind(('127.0.0.1',4310))
PY

if [[ ! -x .venv-demo/bin/python ]]; then
  python3 -m venv .venv-demo || { echo 'Virtual environment creation failed. Install python3-venv and retry.' >&2; exit 1; }
fi
.venv-demo/bin/python -m pip install --disable-pip-version-check -r tools/live_demo/requirements.txt
if ((!NO_BUILD)); then
  "${COMPOSE[@]}" run --rm --no-deps maven -B -ntp -pl spark -DskipTests package
  "${COMPOSE[@]}" build backend frontend
else
  [[ -f spark/target/spark-jobs.jar ]] || { echo 'Missing Spark JAR. Run ./start.sh without --no-build.' >&2; exit 1; }
  docker image inspect plant-stream-backend:local plant-stream-frontend:local >/dev/null
fi
.venv-demo/bin/python tools/live_demo/demo.py start
if ((WITH_TOOLS)); then
  docker compose -p "${PLANT_STREAM_PROJECT}-tools" -f tools/live_demo/observability.compose.yml up -d
fi
echo 'Monitor and step-by-step: http://localhost:4310/?view=walkthrough'
echo 'Angular: http://localhost:8088 ; Spark UI: http://localhost:4041 ; Kafka Console: http://localhost:8089'
echo 'The monitor shows initialization progress; controls unlock when A has fresh results for BR1–BR8.'
