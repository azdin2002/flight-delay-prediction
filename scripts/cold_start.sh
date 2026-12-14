#!/usr/bin/env bash
# Wait up to 5 minutes for the core stack after a WSL restart; no writes.
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

VERIFY=0
for arg in "$@"; do
  case "$arg" in
    --verify) VERIFY=1 ;;
    -h|--help) echo "Usage: scripts/cold_start.sh [--verify]"; exit 0 ;;
    *) echo "ERROR: unknown flag: $arg" >&2; exit 2 ;;
  esac
done

DEADLINE=$(( $(date +%s) + 300 ))
CORE=(
  flight-prediction-postgres
  flight-prediction-namenode
  flight-prediction-datanode
  flight-prediction-hive-metastore
  flight-prediction-spark-master
  flight-prediction-spark-worker
  flight-prediction-spark-thrift
)
HEALTHY=(flight-prediction-postgres flight-prediction-hive-metastore flight-prediction-spark-thrift)

docker info >/dev/null 2>&1 || { echo "native Docker engine unavailable" >&2; exit 1; }
echo "engine_id=$(docker info --format '{{.ID}}') (runtime check, no hardcoded ID)"

status_table() {
  printf '%-32s %-24s %s\n' CONTAINER HEALTH SAFEMODE
  local container status health safe
  for container in "${CORE[@]}"; do
    status="$(docker ps --filter "name=^/${container}$" --format '{{.Status}}')"
    [[ -n "$status" ]] || status=MISSING
    health="$(docker inspect "$container" --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}n/a{{end}}' 2>/dev/null)"
    [[ -n "$health" ]] || health=n/a
    printf '%-32s %-24s %s\n' "$container" "$health" "$status"
  done
  safe="$(docker exec flight-prediction-namenode hdfs dfsadmin -safemode get 2>/dev/null)"
  printf '%-32s %-24s %s\n' hdfs_namenode n/a "$safe"
}

while :; do
  ready=1
  names="$(docker ps --format '{{.Names}}')"
  for container in "${CORE[@]}"; do
    grep -qx "$container" <<<"$names" || ready=0
  done
  for container in "${HEALTHY[@]}"; do
    health="$(docker inspect "$container" --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}n/a{{end}}' 2>/dev/null)"
    [[ "$health" == "healthy" ]] || ready=0
  done
  safe="$(docker exec flight-prediction-namenode hdfs dfsadmin -safemode get 2>/dev/null)"
  [[ "$safe" == "Safe mode is OFF" ]] || ready=0

  if (( ready )); then
    echo "cold start READY"
    break
  fi
  if (( $(date +%s) >= DEADLINE )); then
    echo "TIMEOUT after 300 s" >&2
    status_table
    exit 1
  fi
  sleep 10
done

status_table

if (( VERIFY )); then
  bash scripts/run_pipeline.sh --verify-only
fi
