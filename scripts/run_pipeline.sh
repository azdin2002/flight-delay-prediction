#!/usr/bin/env bash
# Check-then-run pipeline driver. Read-only in --dry-run and --verify-only.
# Never deletes, overwrites or force-writes anything.
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

DRY=0
VERIFY=0
DEMO=0
usage() {
  echo "Usage: scripts/run_pipeline.sh [--dry-run|--verify-only] [--demo]"
  echo "  --dry-run      print planned steps and commands only (no jobs, no counts)"
  echo "  --verify-only  read-only counts and checks; execute no writes"
  echo "  --demo         use flight_delay_demo and /flight-delay/demo paths"
}
for arg in "$@"; do
  case "$arg" in
    --dry-run) DRY=1 ;;
    --verify-only) VERIFY=1 ;;
    --demo) DEMO=1 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "ERROR: unknown flag: $arg" >&2; usage >&2; exit 2 ;;
  esac
done
if (( DRY && VERIFY )); then
  echo "ERROR: --dry-run and --verify-only are mutually exclusive" >&2
  exit 2
fi

DEMO_TMP=/tmp/flight-delay-demo
if (( DEMO )); then
  LOG_DIR="$DEMO_TMP/logs"
else
  LOG_DIR="$ROOT/logs"
fi
mkdir -p "$LOG_DIR"
LOG_FILE="$LOG_DIR/run_pipeline_$(date -u +%Y%m%dT%H%M%SZ).log"
exec > >(tee -a "$LOG_FILE") 2>&1

NAMENODE=flight-prediction-namenode
THRIFT=flight-prediction-spark-thrift
SUPERSET=flight-prediction-superset
NETWORK=flight_prediction_network
SPARK_IMAGE=flight-prediction-spark:4.2.1
MEM_GATE_KB=2621440          # 2.5 GiB
SHUFFLE=64
EXPECTED_CONTAINERS=(
  flight-prediction-postgres
  flight-prediction-namenode
  flight-prediction-datanode
  flight-prediction-hive-metastore
  flight-prediction-spark-master
  flight-prediction-spark-worker
  flight-prediction-spark-thrift
)
PROD_TABLES=(
  raw_airlines raw_airports raw_flights raw_airport_id_mapping
  raw_bts_coordinates airlines airports flights airport_id_mapping
  bts_airport_reference curated_flights
  kpi_airline kpi_airport kpi_monthly kpi_hour kpi_causes
  model_comparison model_confusion model_feature_importance
  kpi_model_airline_month model_predictions_test
)
KPI_TABLES=(kpi_airline kpi_airport kpi_monthly kpi_hour kpi_causes)
KPI_COUNTS=(14 644 12 24 5)
MODEL_TABLES=(model_comparison model_confusion model_feature_importance model_predictions_test kpi_model_airline_month)
MODEL_COUNTS=(6 6 9 932084 26)
SUPERSET_UUID=506a05d3-5518-4ded-82e7-983ba0b3bbc2
DEMO_ROWS=0   # computed from the deterministic extract in demo mode

log() { printf '%s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*"; }
fail() { log "FAIL $*"; exit 1; }
report() { printf '%-24s %-12s %s\n' "step=$1" "$2" "$3"; }
print_cmd() { printf '  CMD:'; printf ' %q' "$@"; printf '\n'; }

# Every real mode requires the local images; --dry-run stays fully offline.
if (( ! DRY )); then
  log "Checking required Docker images"
  python3 "$ROOT/scripts/check_images.py" \
    || fail "required Docker images are missing; run the printed build commands first"
fi

# Dry-run only prints the plan. It must not start Spark jobs or run counts.
print_plan() {
  local dir name db curated raw parquet analytics
  db=flight_delay; curated=curated_flights
  raw=/flight-delay/raw; parquet=/flight-delay/processed; analytics=/flight-delay/analytics
  if (( DEMO )); then
    db=flight_delay_demo; curated=curated_flights_demo
    raw=/flight-delay/demo/raw; parquet=/flight-delay/demo/processed
    analytics=/flight-delay/demo/analytics
  fi
  printf 'PLAN mode=%s (no commands executed)\n' "$([ $DEMO -eq 1 ] && echo demo || echo production)"
  if (( DEMO )); then
    printf '  CMD: python3 scripts/demo_extract.py data/raw/flights.csv %s/flights.csv\n' "$DEMO_TMP"
    printf '  INFO: rows = lines - header; sha256 recorded in %s/extract_manifest.json\n' "$DEMO_TMP"
  fi
  for dir in "$raw/flights" "$raw/airlines" "$raw/airports"; do
    (( DEMO )) && [[ "$dir" != "$raw/flights" ]] && continue
    printf '  CMD: docker exec %s hdfs dfs -mkdir -p %s\n' "$NAMENODE" "$dir"
  done
  for name in flights airlines airports; do
    (( DEMO )) && [[ "$name" != flights ]] && continue
    printf '  CMD: docker exec -i %s hdfs dfs -put - %s/%s/%s.csv < local_csv\n' \
      "$NAMENODE" "$raw" "$name" "$name"
  done
  if (( DEMO )); then
    printf '  CMD: spark-submit --master local[*] scripts/create_demo_flights.py\n'
  else
    printf '  CMD: spark-submit --master local[*] scripts/setup_hive.py\n'
  fi
  printf '  CMD: spark-submit jobs/etl/transform_flights.py --write --output-path hdfs://namenode:9000%s/flights_partitioned --database %s --source-table %s\n' \
    "$parquet" "$db" "$([ $DEMO -eq 1 ] && echo flights_demo || echo flights)"
  printf '  CMD: beeline -f sql/analytics/register_curated.sql (demo: generated %s/register_curated_demo.sql)\n' "$DEMO_TMP"
  printf '  CMD: spark-submit jobs/analytics/build_kpis.py --write --base-path hdfs://namenode:9000%s --database %s --source-table %s --reference-database flight_delay\n' \
    "$analytics" "$db" "$curated"
  printf '  CMD: beeline -f sql/analytics/register_kpis.sql (demo: generated %s/register_kpis_demo.sql)\n' "$DEMO_TMP"
  if (( DEMO )); then
    printf '  SKIP: ML stage 2 (demo excludes production model tables)\n'
  else
    printf '  CMD: spark-submit jobs/ml/stage2_persist.py <mode> --run-id <id> (requires approval)\n'
    printf '  CMD: beeline -f sql/ml/*.sql\n'
  fi
  printf '  CHECK: Superset dashboard uuid=%s; if absent: superset import-dashboards --path dashboards/flight_delay_dashboard_export.zip\n' "$SUPERSET_UUID"
  printf '  NOTE: publish via UI or API PUT /api/v1/dashboard/<id> {"published": true}\n'
}

# --- gates -----------------------------------------------------------------
engine_gate() {
  local id names container
  id="$(docker info --format '{{.ID}}' 2>/dev/null)" || fail "docker info failed; is the native engine running?"
  log "engine_id=$id (checked at runtime, not hardcoded)"
  names="$(docker ps --format '{{.Names}}')" || fail "docker ps failed"
  for container in "${EXPECTED_CONTAINERS[@]}"; do
    grep -qx "$container" <<<"$names" || fail "expected container is not running: $container"
  done
  log "expected flight-prediction-* containers present"
}

mem_available_kb() { awk '/MemAvailable/ {print $2}' /proc/meminfo; }
mem_gate() {
  local available
  available="$(mem_available_kb)"
  log "memory gate: MemAvailable=${available} kB; required>=${MEM_GATE_KB} kB"
  (( available >= MEM_GATE_KB )) || fail "not enough memory for a Spark job"
}

# --- read-only helpers ------------------------------------------------------
hdfs_ro() { docker exec "$NAMENODE" hdfs dfs "$@"; }
hdfs_exists() { hdfs_ro -test -e "$1" >/dev/null 2>&1; }
hdfs_dir_exists() { hdfs_ro -test -d "$1" >/dev/null 2>&1; }
hdfs_size() { hdfs_ro -du -s "$1" | awk 'NR==1 {print $1}'; }

beeline_ro() {
  docker exec "$THRIFT" /opt/spark/bin/beeline \
    -u jdbc:hive2://localhost:10000/flight_delay -n hadoop \
    --silent=true --outputformat=csv2 -e "$1" 2>/dev/null
}
db_exists() {
  beeline_ro "SHOW DATABASES" | grep -qx "$1"
}
table_exists() {
  beeline_ro "SHOW TABLES IN $1" | awk -F, -v target="$2" \
    'NR > 1 && $2 == target {found = 1} END {exit !found}'
}
table_count() {
  local value
  value="$(beeline_ro "SELECT count(*) FROM flight_delay.$1" | tail -n 1)"
  [[ "$value" =~ ^[0-9]+$ ]] || { echo "ERR"; return 1; }
  echo "$value"
}

# --- write helpers ----------------------------------------------------------
run_cmd() {
  if (( DRY || VERIFY )); then
    printf '  NOT EXECUTED (read-only mode):'; printf ' %q' "$@"; printf '\n'
    return 0
  fi
  print_cmd "$@"
  "$@" || fail "command failed: $*"
}
run_shell() {
  local description="$1"; shift
  if (( DRY || VERIFY )); then
    printf '  NOT EXECUTED (read-only mode): %s\n' "$description"
    return 0
  fi
  log "RUN $description"
  bash -c "$description" || fail "command failed: $description"
}
spark_client() {
  # $1 = entrypoint, remaining = arguments to that entrypoint
  local entrypoint="$1"; shift
  local -a cmd=(
    docker run --rm --network "$NETWORK" --memory 1536m
    -v "$ROOT:/workspace:ro" -w /workspace
    -v flight_prediction_spark_ivy:/opt/spark/.home/.ivy2.5.2
    -v "$ROOT/docker/spark/conf/spark-defaults.conf:/opt/spark/conf/spark-defaults.conf:ro"
    -v "$ROOT/docker/spark/conf/hdfs-site.xml:/opt/spark/conf/hdfs-site.xml:ro"
    -e SPARK_HOME=/opt/spark
    -e HADOOP_USER_NAME=hadoop
    -e PYTHONPATH=/workspace:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.9-src.zip
    --entrypoint "$entrypoint" "$SPARK_IMAGE"
  )
  if (( DRY || VERIFY )); then
    print_cmd "${cmd[@]}" "$@"
    return 0
  fi
  print_cmd "${cmd[@]}" "$@"
  "${cmd[@]}" "$@" || fail "spark client failed: $*"
}
spark_submit() {
  spark_client /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 --deploy-mode client \
    --conf spark.driver.memory=768m --conf spark.executor.memory=768m \
    --conf spark.executor.cores=1 --conf spark.cores.max=1 \
    --conf spark.sql.shuffle.partitions="$SHUFFLE" "$@"
}
beeline_write() {
  local sql="$1"
  if (( DRY || VERIFY )); then
    printf '  NOT EXECUTED (read-only mode): beeline -f /dev/stdin (%s lines)\n' \
      "$(printf '%s\n' "$sql" | wc -l)"
    return 0
  fi
  printf '%s\n' "$sql" | docker exec -i "$THRIFT" /opt/spark/bin/beeline \
    -u jdbc:hive2://localhost:10000/flight_delay -n hadoop \
    --silent=true --outputformat=csv2 -f /dev/stdin \
    || fail "beeline DDL failed"
}

# Live UUID lookup. Never echoes credentials. Sets SUPERSET_COUNT and
# SUPERSET_PUBLISHED for the caller.
check_superset_uuid() {
  local token payload
  set -a
  . "$ROOT/.env" || return 2
  set +a
  token="$(curl -sS --max-time 15 -X POST http://127.0.0.1:8088/api/v1/security/login \
    -H 'Content-Type: application/json' \
    -d "{\"username\":\"$SUPERSET_ADMIN_USER\",\"password\":\"$SUPERSET_ADMIN_PASSWORD\",\"provider\":\"db\"}" \
    | python3 -c 'import json,sys;print(json.load(sys.stdin).get("access_token",""))' 2>/dev/null)" || return 2
  [[ -n "$token" ]] || return 2
  payload="$(curl -sS --max-time 15 -G \
    --data-urlencode "q={\"filters\":[{\"col\":\"uuid\",\"opr\":\"eq\",\"value\":\"$SUPERSET_UUID\"}]}" \
    -H "Authorization: Bearer $token" \
    http://127.0.0.1:8088/api/v1/dashboard/ 2>/dev/null)" || return 2
  read -r SUPERSET_COUNT SUPERSET_PUBLISHED < <(
    python3 -c 'import json,sys
d=json.load(sys.stdin); r=d.get("result",[])
print(len(r), bool(r) and bool(r[0].get("published", False)))' <<<"$payload"
  ) || return 2
  log "Superset UUID check: count=$SUPERSET_COUNT published=$SUPERSET_PUBLISHED"
  return 0
}

log "run_pipeline starting mode=$([ $DRY -eq 1 ] && echo dry-run || ([ $VERIFY -eq 1 ] && echo verify-only || echo execute)) demo=$DEMO"
log "log_file=$LOG_FILE"
engine_gate
if (( DRY )); then
  print_plan
  log "dry-run finished: planned only, no Spark job and no count query"
  exit 0
fi
log "mem_available_now=$(mem_available_kb) kB"

RAW_DIRS=(/flight-delay/raw/flights /flight-delay/raw/airlines /flight-delay/raw/airports)
PARQUET_PATH=/flight-delay/processed/flights_partitioned
ANALYTICS_PATH=/flight-delay/analytics
MODEL_ROOT=/flight-delay/models/arrival_delay_pipeline/v1
DB=flight_delay
CURATED=curated_flights
if (( DEMO )); then
  RAW_DIRS=(/flight-delay/demo/raw/flights)
  PARQUET_PATH=/flight-delay/demo/processed/flights_partitioned
  ANALYTICS_PATH=/flight-delay/demo/analytics
  DB=flight_delay_demo
  CURATED=curated_flights_demo
fi

# --- 1. HDFS directories ----------------------------------------------------
# Production jobs write as HDFS user hadoop (HADOOP_USER_NAME=hadoop), so the
# zones are owned by hadoop:supergroup. Create missing zones and chown only
# directories we created or that are empty; never chown a populated zone.
ALL_ZONES=(
  /flight-delay/raw /flight-delay/reference /flight-delay/processed
  /flight-delay/analytics /flight-delay/models /flight-delay/checkpoints
)
if (( DEMO )); then
  ALL_ZONES+=(
    /flight-delay/demo /flight-delay/demo/raw /flight-delay/demo/raw/flights
    /flight-delay/demo/processed /flight-delay/demo/analytics
  )
fi
ensure_zone() {
  local path="$1" chown_needed=0
  if hdfs_dir_exists "$path"; then
    if [[ -z "$(hdfs_ro -ls -A "$path" 2>/dev/null)" ]]; then chown_needed=1; fi
  else
    run_cmd docker exec "$NAMENODE" hdfs dfs -mkdir -p "$path" || return 1
    chown_needed=1
  fi
  if (( chown_needed )); then
    run_cmd docker exec "$NAMENODE" hdfs dfs -chown hadoop:supergroup "$path" || return 1
  fi
  return 0
}
missing_dirs=()
for dir in "${ALL_ZONES[@]}"; do
  hdfs_dir_exists "$dir" || missing_dirs+=("$dir")
done
if (( ${#missing_dirs[@]} == 0 )); then
  report hdfs_directories DONE "all ${#ALL_ZONES[@]} zones exist"
elif (( VERIFY )); then
  report hdfs_directories MISSING "${missing_dirs[*]}"
else
  for dir in "${ALL_ZONES[@]}"; do
    ensure_zone "$dir" || fail "could not prepare zone: $dir"
  done
  report hdfs_directories READY "${#ALL_ZONES[@]} zones; created/fixed ${missing_dirs[*]}"
fi

# --- 2. CSV upload ----------------------------------------------------------
if (( DEMO )); then
  mkdir -p "$DEMO_TMP"
  [[ -f data/raw/flights.csv ]] || fail "demo source missing: data/raw/flights.csv"
  python3 "$ROOT/scripts/demo_extract.py" data/raw/flights.csv \
    "$DEMO_TMP/flights.csv" > "$DEMO_TMP/extract_manifest.json" \
    || fail "demo extract failed"
  DEMO_ROWS="$(python3 -c 'import json,sys;print(json.load(open(sys.argv[1]))["rows"])' \
    "$DEMO_TMP/extract_manifest.json")"
  log "demo extract manifest: $(cat "$DEMO_TMP/extract_manifest.json")"
  log "demo expected_rows derived from extract lines minus header: $DEMO_ROWS"
fi
csv_files=(flights airlines airports)
if (( DEMO )); then csv_files=(flights); fi
for name in "${csv_files[@]}"; do
  local_file="data/raw/${name}.csv"
  remote_file="/flight-delay$([ $DEMO -eq 1 ] && echo /demo)/raw/${name}/${name}.csv"
  if (( DEMO )) && [[ "$name" == "flights" ]]; then
    local_file="$DEMO_TMP/flights.csv"
  fi
  [[ -f "$local_file" ]] || fail "local CSV missing: $local_file"
  local_size="$(stat -c%s "$local_file")"
  if hdfs_exists "$remote_file"; then
    remote_size="$(hdfs_size "$remote_file")"
    if [[ "$local_size" == "$remote_size" ]]; then
      report "csv_$name" DONE "size=$local_size matches HDFS"
    else
      fail "partial state: $remote_file exists with size=$remote_size, local=$local_size"
    fi
  else
    if (( DRY || VERIFY )); then
      report "csv_$name" MISSING "$remote_file (local size=$local_size)"
    else
      run_shell "docker exec -i $NAMENODE hdfs dfs -put - $remote_file < $local_file" \
        "docker exec -i $NAMENODE hdfs dfs -put - '$remote_file' < '$local_file'"
      report "csv_$name" UPLOADED "size=$local_size"
    fi
  fi
done

# --- 3. Hive setup ----------------------------------------------------------
if (( DEMO )); then
  if db_exists "$DB" && table_exists "$DB" raw_flights_demo && table_exists "$DB" flights_demo; then
    report setup_hive DONE "demo database and typed view exist"
  elif db_exists "$DB" || table_exists "$DB" raw_flights_demo || table_exists "$DB" flights_demo; then
    fail "partial demo Hive state"
  else
    mem_gate
    spark_client /opt/spark/bin/spark-submit --master 'local[*]' \
      /workspace/scripts/create_demo_flights.py
    report setup_hive TODO "create demo database and typed view"
  fi
else
  missing_tables=()
  for table in "${PROD_TABLES[@]}"; do
    table_exists flight_delay "$table" || missing_tables+=("$table")
  done
  if (( ${#missing_tables[@]} == 0 )); then
    report setup_hive DONE "${#PROD_TABLES[@]} production tables exist"
  elif (( ${#missing_tables[@]} == ${#PROD_TABLES[@]} )); then
    mem_gate
    spark_client /opt/spark/bin/spark-submit --master 'local[*]' \
      /workspace/scripts/setup_hive.py
    report setup_hive TODO "run scripts/setup_hive.py"
  else
    fail "partial production Hive state; missing: ${missing_tables[*]}"
  fi
fi

# --- 4. ETL -----------------------------------------------------------------
expected_rows=$([ $DEMO -eq 1 ] && echo "$DEMO_ROWS" || echo 5819079)
if table_exists "$DB" "$CURATED"; then
  actual="$(beeline_ro "SELECT count(*) FROM $DB.$CURATED" | tail -n 1)"
  if [[ "$actual" == "$expected_rows" ]]; then
    report etl DONE "$DB.$CURATED rows=$actual"
  else
    fail "unexpected $DB.$CURATED rows=$actual (expected $expected_rows)"
  fi
elif hdfs_exists "$PARQUET_PATH"; then
  report etl DONE "Parquet output already present; table registration pending"
else
  mem_gate
  etl_args=(
    /workspace/jobs/etl/transform_flights.py --write
    --output-path "hdfs://namenode:9000${PARQUET_PATH}"
    --app-name FlightDelayETL --shuffle-partitions "$SHUFFLE"
  )
  if (( DEMO )); then
    etl_args+=(--database "$DB" --source-table flights_demo --expected-rows "$DEMO_ROWS")
  fi
  spark_submit "${etl_args[@]}"
  report etl TODO "ETL not yet run"
fi

# --- 5. Register curated table ---------------------------------------------
if table_exists "$DB" "$CURATED"; then
  report register_curated DONE "$DB.$CURATED exists"
else
  if (( DEMO )); then
    sed -e "s/flight_delay\./${DB}./g" \
        -e "s#/flight-delay/processed/#/flight-delay/demo/processed/#g" \
        -e "s/curated_flights/curated_flights_demo/g" \
        sql/analytics/register_curated.sql > "$DEMO_TMP/register_curated_demo.sql"
    beeline_write "$(cat "$DEMO_TMP/register_curated_demo.sql")"
  else
    beeline_write "$(cat sql/analytics/register_curated.sql)"
  fi
  report register_curated TODO "DDL printed above"
fi

# --- 6. KPI job -------------------------------------------------------------
if (( DEMO )); then
  demo_ready=1
  for name in "${KPI_TABLES[@]}"; do
    table_exists "$DB" "${name}_demo" || demo_ready=0
  done
  if (( demo_ready )); then
    report kpi_job DONE "demo KPI tables exist"
  else
    mem_gate
    spark_submit /workspace/jobs/analytics/build_kpis.py --write \
      --base-path "hdfs://namenode:9000${ANALYTICS_PATH}" \
      --database "$DB" --source-table "$CURATED" \
      --reference-database flight_delay --expected-rows "$DEMO_ROWS" \
      --app-name FlightDelayDemoAnalytics
    report kpi_job TODO "demo KPI job not yet run"
  fi
else
  kpi_ok=1
  for index in "${!KPI_TABLES[@]}"; do
    table="${KPI_TABLES[$index]}"; expected="${KPI_COUNTS[$index]}"
    if ! table_exists flight_delay "$table"; then kpi_ok=0; continue; fi
    actual="$(table_count "$table")"
    if [[ "$actual" != "$expected" ]]; then
      fail "unexpected $table rows=$actual (expected $expected)"
    fi
  done
  if (( kpi_ok )); then
    report kpi_job DONE "counts ${KPI_COUNTS[*]} verified"
  else
    mem_gate
    spark_submit /workspace/jobs/analytics/build_kpis.py --write \
      --base-path "hdfs://namenode:9000${ANALYTICS_PATH}" \
      --app-name FlightDelayAnalytics
    report kpi_job TODO "production KPI job not yet run"
  fi
fi

# --- 7. Register KPI tables -------------------------------------------------
if (( DEMO )); then
  sed -e "s#/flight-delay/analytics/#/flight-delay/demo/analytics/#g" \
      -e "s/^CREATE EXTERNAL TABLE flight_delay\.\(kpi_[a-z_]*\)/CREATE EXTERNAL TABLE ${DB}.\1_demo/" \
      sql/analytics/register_kpis.sql > "$DEMO_TMP/register_kpis_demo.sql"
  demo_kpi_sql="$DEMO_TMP/register_kpis_demo.sql"
else
  demo_kpi_sql="sql/analytics/register_kpis.sql"
fi
kpi_registered=1
for name in "${KPI_TABLES[@]}"; do
  if (( DEMO )); then name="${name}_demo"; fi
  table_exists "$DB" "$name" || kpi_registered=0
done
if (( kpi_registered )); then
  report register_kpis DONE "all KPI tables exist in $DB"
else
  beeline_write "$(cat "$demo_kpi_sql")"
  report register_kpis TODO "DDL printed above"
fi

# --- 8. ML stage 2 ----------------------------------------------------------
if (( DEMO )); then
  report ml_stage2 SKIP "demo excludes ML; dashboard uses production model tables"
  report register_models SKIP "demo excludes ML model tables"
else
  ml_ok=1
  hdfs_exists "$MODEL_ROOT/manifest.json" || ml_ok=0
  for index in "${!MODEL_TABLES[@]}"; do
    table="${MODEL_TABLES[$index]}"; expected="${MODEL_COUNTS[$index]}"
    if ! table_exists flight_delay "$table"; then ml_ok=0; continue; fi
    actual="$(table_count "$table")"
    if [[ "$actual" != "$expected" ]]; then
      fail "unexpected $table rows=$actual (expected $expected)"
    fi
  done
  if (( ml_ok )); then
    report ml_stage2 DONE "model manifest and counts ${MODEL_COUNTS[*]} verified"
  else
    log "ML stage 2 needs explicit approval: writes model and table outputs"
    mem_gate
    spark_submit /workspace/jobs/ml/stage2_persist.py smoke --run-id pipeline_run
    report ml_stage2 TODO "requires approval before train-write/write-tables"
  fi
  model_registered=1
  for sql in sql/ml/*.sql; do
    table="$(basename "$sql" .sql)"
    table_exists flight_delay "$table" || model_registered=0
  done
  if (( model_registered )); then
    report register_models DONE "all model tables exist"
  else
    for sql in sql/ml/*.sql; do
      beeline_write "$(cat "$sql")"
    done
    report register_models TODO "DDL printed above"
  fi
fi

# --- 9. Superset import and publish ----------------------------------------
EXPORT=dashboards/flight_delay_dashboard_export.zip
if [[ -f "$EXPORT" ]]; then
  report superset_export DONE "zip present ($(stat -c%s "$EXPORT") bytes)"
else
  fail "Superset export zip missing: $EXPORT"
fi
superset_status="$(docker ps -a --filter "name=${SUPERSET}" --format '{{.Status}}')"
if [[ "$superset_status" == Up* ]]; then
  # Check-then-run: query the live API for the committed dashboard UUID.
  # Credentials are sourced silently from .env and never printed.
  if check_superset_uuid; then
    if [[ "$SUPERSET_COUNT" != "0" && "$SUPERSET_PUBLISHED" == "True" ]]; then
      report superset_import DONE "uuid=$SUPERSET_UUID exists and is published"
    else
      report superset_import PARTIAL "uuid=$SUPERSET_UUID exists, published=$SUPERSET_PUBLISHED"
    fi
  elif (( DRY || VERIFY )); then
    report superset_import MISSING "uuid=$SUPERSET_UUID not found; commands printed"
  else
    docker exec -i "$SUPERSET" tee /tmp/flight_delay_dashboard_export.zip < "$EXPORT" >/dev/null \
      || fail "could not copy the export into Superset"
    docker exec "$SUPERSET" superset import-dashboards \
      --path /tmp/flight_delay_dashboard_export.zip \
      --username "$SUPERSET_ADMIN_USER" || fail "Superset import failed"
    report superset_import IMPORTED "uuid=$SUPERSET_UUID"
  fi
else
  report superset_import NOT_VERIFIED "container stopped ($superset_status); kept stopped"
fi
if (( DRY || VERIFY )); then
  printf '  CMD: docker compose --profile dashboard up -d --no-deps --no-build --pull never superset\n'
  printf '  CMD: docker exec -i %s tee /tmp/flight_delay_dashboard_export.zip < %s\n' "$SUPERSET" "$EXPORT"
  printf '  CMD: docker exec %s superset import-dashboards --path /tmp/flight_delay_dashboard_export.zip --username "$SUPERSET_ADMIN_USER"\n' "$SUPERSET"
  printf '  NOTE: publish via UI (Publish) or API PUT /api/v1/dashboard/<id> {"published": true}\n'
fi

log "run_pipeline finished"
