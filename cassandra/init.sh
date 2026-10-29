#!/usr/bin/env bash
# Creates keyspaces and all tables (safe to re-run).
# Usage: bash cassandra/init.sh [host]
set -euo pipefail

HOST="${1:-${CASSANDRA_HOST:-localhost}}"
DIR="$(cd "$(dirname "$0")" && pwd)"

until cqlsh "$HOST" -e "describe keyspaces" >/dev/null 2>&1; do
  echo "waiting for cassandra at $HOST ..."
  sleep 5
done

cqlsh "$HOST" -f "$DIR/keyspaces.cql"
for ks in plant plant_b; do
  cqlsh "$HOST" -k "$ks" -f "$DIR/tables.cql"
  echo "tables ready in keyspace $ks"
done
