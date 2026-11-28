"""Weekly orchestration and validation for the flight-delay platform."""

import json
import os
import re
import subprocess
from datetime import datetime, timedelta

import requests
from airflow import DAG
from airflow.operators.python import PythonOperator

WEBHDFS_BASE = "http://namenode:9870/webhdfs/v1"
WEBHDFS_USER = "hadoop"
BEELINE = "/opt/spark/bin/beeline"
BEELINE_URL = "jdbc:hive2://spark-thrift:10000/flight_delay"

LOCAL_FILES = [
    "/data/raw/flights.csv",
    "/data/raw/airlines.csv",
    "/data/raw/airports.csv",
    "/data/reference/airport_id_mapping.csv",
    "/data/reference/bts_master_coordinate.csv",
]
HDFS_TARGETS = {
    "/data/raw/flights.csv": "/flight-delay/raw/flights/flights.csv",
    "/data/raw/airlines.csv": "/flight-delay/raw/airlines/airlines.csv",
    "/data/raw/airports.csv": "/flight-delay/raw/airports/airports.csv",
    "/data/reference/airport_id_mapping.csv": "/flight-delay/reference/airport_id_mapping/airport_id_mapping.csv",
    "/data/reference/bts_master_coordinate.csv": "/flight-delay/reference/bts_master_coordinate/bts_master_coordinate.csv",
}
EXPECTED_FLIGHTS_SIZE = 592406591
EXPECTED_DATA_ROWS = {"flights.csv": 5819079, "airlines.csv": 14, "airports.csv": 322}
FLIGHTS_HEADER = (
    "YEAR", "MONTH", "DAY", "AIRLINE", "ORIGIN_AIRPORT",
    "DESTINATION_AIRPORT", "ARRIVAL_DELAY", "CANCELLED",
)
MANIFEST_PATH = "/flight-delay/models/arrival_delay_pipeline/v1/manifest.json"
EXPECTED_TABLES = {
    "kpi_airline", "kpi_airport", "kpi_monthly", "kpi_hour", "kpi_causes",
    "model_comparison", "model_confusion", "model_feature_importance",
    "kpi_model_airline_month", "model_predictions_test", "curated_flights",
    "raw_airlines", "raw_airports", "raw_flights", "raw_airport_id_mapping",
    "raw_bts_coordinates", "airlines", "airports", "flights",
    "airport_id_mapping", "bts_airport_reference",
}
EXPECTED_PARTITIONS = 162
EXPECTED_KPI_COUNTS = {
    "kpi_airline": 14,
    "kpi_airport": 644,
    "kpi_monthly": 12,
    "kpi_hour": 24,
    "kpi_causes": 5,
}
EXPECTED_ML_COUNTS = {
    "model_comparison": 6,
    "model_confusion": 6,
    "model_feature_importance": 9,
    "model_predictions_test": 932084,
    "kpi_model_airline_month": 26,
}
EXPECTED_CONFUSION = (424808, 346387, 63959, 96930)


def _webhdfs_params(op, **extra):
    params = {"op": op, "user.name": WEBHDFS_USER}
    params.update(extra)
    return params


def _webhdfs_status(hdfs_path):
    return requests.get(
        WEBHDFS_BASE + hdfs_path,
        params=_webhdfs_params("GETFILESTATUS"),
        timeout=30,
    )


def upload_file(local_path, hdfs_path, allow_upload=True):
    """Upload one local file through WebHDFS, never overwriting an existing file."""
    if not os.path.isfile(local_path):
        raise FileNotFoundError(f"local file missing: {local_path}")
    local_size = os.path.getsize(local_path)
    status = _webhdfs_status(hdfs_path)
    if status.status_code == 200:
        remote_size = int(status.json()["FileStatus"]["length"])
        if remote_size == local_size:
            print(f"{hdfs_path}: exists, size match, skipped")
            return
        raise RuntimeError(
            f"{hdfs_path}: exists with size {remote_size}, local size {local_size}; refusing overwrite"
        )
    if status.status_code != 404:
        raise RuntimeError(f"{hdfs_path}: GETFILESTATUS returned {status.status_code}")
    if not allow_upload:
        raise RuntimeError(f"{hdfs_path}: missing and upload_missing is false")

    parent = hdfs_path.rsplit("/", 1)[0]
    mkdir = requests.put(
        WEBHDFS_BASE + parent,
        params=_webhdfs_params("MKDIRS"),
        timeout=60,
    )
    if mkdir.status_code not in (200, 201):
        raise RuntimeError(f"{parent}: MKDIRS returned {mkdir.status_code}")

    create = requests.put(
        WEBHDFS_BASE + hdfs_path,
        params=_webhdfs_params("CREATE", overwrite="false"),
        allow_redirects=False,
        timeout=60,
    )
    if create.status_code != 307 or "Location" not in create.headers:
        raise RuntimeError(f"{hdfs_path}: CREATE returned {create.status_code} without a redirect")
    with open(local_path, "rb") as handle:
        upload = requests.put(create.headers["Location"], data=handle, timeout=600)
    if upload.status_code != 201:
        raise RuntimeError(f"{hdfs_path}: datanode PUT returned {upload.status_code}")

    verified = _webhdfs_status(hdfs_path)
    if verified.status_code != 200:
        raise RuntimeError(f"{hdfs_path}: post-upload GETFILESTATUS returned {verified.status_code}")
    remote_size = int(verified.json()["FileStatus"]["length"])
    if remote_size != local_size:
        raise RuntimeError(f"{hdfs_path}: post-upload size {remote_size} != local {local_size}")
    print(f"{hdfs_path}: uploaded and verified {remote_size} bytes")


def _beeline(sql):
    env = os.environ.copy()
    env["HOME"] = "/tmp"
    command = [
        BEELINE, "-u", BEELINE_URL, "-n", "hadoop",
        "--silent=true", "--outputformat=csv2", "-e", sql,
    ]
    result = subprocess.run(
        command, capture_output=True, text=True, timeout=120, env=env
    )
    if result.returncode != 0:
        tail = "\n".join(result.stderr.splitlines()[-20:])
        raise RuntimeError(f"beeline failed for {sql!r}: {tail}")
    return [line.strip() for line in result.stdout.splitlines() if line.strip()]


def _scalar(sql):
    for line in reversed(_beeline(sql)):
        value = line.split(",")[-1].strip()
        try:
            return int(value)
        except ValueError:
            continue
    raise RuntimeError(f"no integer result for {sql!r}")


def _float_scalar(sql):
    for line in reversed(_beeline(sql)):
        value = line.split(",")[-1].strip()
        try:
            return float(value)
        except ValueError:
            continue
    raise RuntimeError(f"no numeric result for {sql!r}")


def check_files():
    for path in LOCAL_FILES:
        if not os.path.isfile(path):
            raise FileNotFoundError(f"missing input: {path}")
        size = os.path.getsize(path)
        if size <= 0:
            raise RuntimeError(f"empty input: {path}")
        print(f"{path}: {size} bytes")
    flights_size = os.path.getsize("/data/raw/flights.csv")
    if flights_size != EXPECTED_FLIGHTS_SIZE:
        raise RuntimeError(f"flights.csv size {flights_size} != {EXPECTED_FLIGHTS_SIZE}")


def upload_to_hdfs(**context):
    allow = bool(context.get("params", {}).get("upload_missing", False))
    for local_path, hdfs_path in HDFS_TARGETS.items():
        print(f"checking {local_path} -> {hdfs_path}")
        upload_file(local_path, hdfs_path, allow_upload=allow)


def quality_check():
    for name, expected in EXPECTED_DATA_ROWS.items():
        path = os.path.join("/data/raw", name)
        lines = 0
        header = ""
        with open(path, "r", encoding="utf-8", errors="replace") as handle:
            for number, line in enumerate(handle):
                if number == 0:
                    header = line
                lines += 1
        rows = lines - 1
        print(f"{name}: {rows} data rows")
        if rows != expected:
            raise RuntimeError(f"{name}: {rows} rows != {expected}")
        if name == "flights.csv":
            columns = {column.strip().upper() for column in header.split(",")}
            missing = [column for column in FLIGHTS_HEADER if column not in columns]
            if missing:
                raise RuntimeError(f"flights.csv header missing: {missing}")


def ensure_hive():
    for sql in (
        "CREATE DATABASE IF NOT EXISTS flight_delay",
        "MSCK REPAIR TABLE flight_delay.curated_flights",
    ):
        _beeline(sql)
        print(f"executed: {sql}")
    tables = set()
    for line in _beeline("SHOW TABLES IN flight_delay")[1:]:
        fields = line.split(",")
        if len(fields) >= 2:
            tables.add(fields[1].strip())
    print(f"tables found: {len(tables)}")
    if tables != EXPECTED_TABLES:
        raise RuntimeError(f"table set differs: missing={EXPECTED_TABLES - tables}, extra={tables - EXPECTED_TABLES}")
    raw_partitions = _beeline("SHOW PARTITIONS flight_delay.curated_flights")
    partition_lines = [
        line for line in raw_partitions
        if line and line != "partition" and not line.startswith("0: jdbc:hive2://")
    ]
    pattern = re.compile(r"^airline=[^/]+/month=\d{1,2}$")
    invalid = [line for line in partition_lines if not pattern.fullmatch(line)]
    if invalid:
        raise RuntimeError(f"invalid partition lines: {invalid[:5]}")
    print(f"curated_flights partitions: {len(partition_lines)}")
    if len(partition_lines) != EXPECTED_PARTITIONS:
        raise RuntimeError(f"partition count {len(partition_lines)} != {EXPECTED_PARTITIONS}")


def validate_curated_and_kpis():
    curated = _scalar("SELECT count(*) FROM flight_delay.curated_flights")
    print(f"curated_flights: {curated}")
    if curated != 5819079:
        raise RuntimeError(f"curated_flights count {curated} != 5819079")
    for name, expected in EXPECTED_KPI_COUNTS.items():
        value = _scalar(f"SELECT count(*) FROM flight_delay.{name}")
        print(f"{name}: {value}")
        if value != expected:
            raise RuntimeError(f"{name} count {value} != {expected}")
    delayed = _scalar("SELECT sum(delayed_flights) FROM flight_delay.kpi_airline")
    eligible = _scalar("SELECT sum(eligible_flights) FROM flight_delay.kpi_airline")
    print(f"kpi_airline delayed_flights={delayed} eligible_flights={eligible}")
    if delayed != 1023498 or eligible != 5714008:
        raise RuntimeError("kpi_airline population totals differ")


def validate_ml_outputs():
    for name, expected in EXPECTED_ML_COUNTS.items():
        value = _scalar(f"SELECT count(*) FROM flight_delay.{name}")
        print(f"{name}: {value}")
        if value != expected:
            raise RuntimeError(f"{name} count {value} != {expected}")
    importance_sum = _float_scalar("SELECT sum(importance) FROM flight_delay.model_feature_importance")
    print(f"feature importance sum: {importance_sum}")
    if abs(importance_sum - 1.0) >= 1e-6:
        raise RuntimeError(f"feature importance sum {importance_sum} != 1.0")
    sql = (
        "SELECT tn,fp,fn,tp FROM flight_delay.model_confusion "
        "WHERE model='decision_tree_balanced_d6' AND `split`='test'"
    )
    row = _beeline(sql)[-1].split(",")
    confusion = tuple(int(value.strip()) for value in row[:4])
    print(f"test confusion: {confusion}")
    if confusion != EXPECTED_CONFUSION:
        raise RuntimeError(f"test confusion {confusion} != {EXPECTED_CONFUSION}")
    manifest = requests.get(
        WEBHDFS_BASE + MANIFEST_PATH,
        params=_webhdfs_params("OPEN"),
        timeout=60,
    )
    if manifest.status_code != 200:
        raise RuntimeError(f"manifest OPEN returned {manifest.status_code}")
    payload = json.loads(manifest.text)
    print(f"manifest keys: {sorted(payload.keys())}")
    if "run_id" in payload:
        print(f"manifest run id: {payload['run_id']}")


default_args = {
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
    "execution_timeout": timedelta(minutes=15),
}

with DAG(
    dag_id="flight_delay_pipeline",
    schedule="@weekly",
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    tags=["flight-delay"],
    params={"upload_missing": False},
    default_args=default_args,
) as dag:
    t_check = PythonOperator(task_id="check_files", python_callable=check_files)
    t_upload = PythonOperator(
        task_id="upload_to_hdfs",
        python_callable=upload_to_hdfs,
        execution_timeout=timedelta(minutes=30),
    )
    t_quality = PythonOperator(task_id="quality_check", python_callable=quality_check)
    t_hive = PythonOperator(task_id="ensure_hive", python_callable=ensure_hive)
    t_curated = PythonOperator(
        task_id="validate_curated_and_kpis", python_callable=validate_curated_and_kpis
    )
    t_ml = PythonOperator(task_id="validate_ml_outputs", python_callable=validate_ml_outputs)

    t_check >> t_upload >> t_quality >> t_hive >> t_curated >> t_ml
