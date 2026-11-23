# Phase 3: Production Promotion and Hive Integration Plan

**Status:** Phase 3 preparation and the explicitly authorized Phase 4 production promotion and Hive registration completed on 2026-11-23. See the execution record below.

This document records the read-only checks completed during Phase 3 on 2026-11-23 and the commands and queries prepared for the later approved promotion. No HDFS paths, Hive objects, metastore records, or infrastructure were changed during that preparation phase.

## Verified staging state

- HDFS source: `hdfs://namenode:9000/flight-delay/processed/staging/flights_partitioned_first_write_20261122T221134Z/`
- Intended production location: `hdfs://namenode:9000/flight-delay/processed/flights_partitioned/`
- Current source read: **5,819,079 rows**, **44 fields**, **162 distinct `(airline, month)` keys**, 162 nonempty Parquet files, 134,399,149 Parquet bytes.
- Schema and partition keys matched the source view; `_SUCCESS` exists; no `_temporary` output was found.
- Production destination was absent at inspection time. Recheck immediately before any future rename.
- The `flight_delay` database and its existing raw external tables and views (`flights`, `airlines`, and `airports`) were inspected and left intact. The catalog did not contain `curated_flights`.
- Phase 2 evidence: `/home/hp/flight-delay-recovery/staging-write-validation-20261123T2036Z/`.
- Phase 3 read-only evidence: `/home/hp/flight-delay-recovery/phase3-production-hive-preparation-20261123T2115Z/`.

## HDFS replication finding

There is one live DataNode, about 888.91 GiB free, no missing or corrupt blocks, and HDFS reports the namespace healthy. The NameNode default replication factor is 1. The staging files have target replication 3 and one live replica each; 162 under-replicated blocks are under the staged dataset, and 164 are reported globally. The two other blocks are the same two pre-existing files in the Hive smoke-test warehouse recorded in the Phase 2 before-write listing; they are not staging files.

The Spark client has no loaded `dfs.replication` or `dfs.blocksize` setting. The NameNode has `dfs.replication=1` and block size 134,217,728 bytes, while the client-created Parquet files request the Hadoop client default replication factor of 3. This explains the under-replication. The files remain readable and are not corrupt. With only one DataNode, loss of that node would remove the sole physical copy of these blocks.

Recommended durable design: provide at least three DataNodes with storage on independent hosts and, where possible, separate racks/failure domains before relying on replication factor 3. If the deployment intentionally remains single-node, a later approved configuration alignment to replication 1 would remove the mismatch but would not provide node-level redundancy. No replication or infrastructure change was made.

## Promotion plan (executed in Phase 4)

The source and destination are on the same HDFS authority and namespace, so promotion can use a NameNode directory rename without copying Parquet blocks. It is expected to be a namespace operation; the source path disappears and the identical directory becomes visible at the destination.

Before approval, ensure the staging run is complete, no process is writing to it, the destination remains absent, the source has `_SUCCESS` and no `_temporary`, and HDFS is healthy. Recheck all paths immediately before the command. The no-overwrite guard below intentionally fails closed if the destination exists.

```bash
docker exec --user hadoop flight-prediction-namenode bash -lc '
  set -euo pipefail
  SRC=/flight-delay/processed/staging/flights_partitioned_first_write_20261122T221134Z
  DST=/flight-delay/processed/flights_partitioned
  hdfs dfs -test -d "$SRC"
  hdfs dfs -test -e "$SRC/_SUCCESS"
  if hdfs dfs -test -e "$SRC/_temporary"; then
    echo "Refusing promotion: source contains _temporary" >&2
    exit 1
  fi
  if hdfs dfs -test -e "$DST"; then
    echo "Refusing promotion: destination already exists" >&2
    exit 1
  fi
  hdfs dfs -mv "$SRC" "$DST"
  hdfs dfs -test -e "$DST/_SUCCESS"
  if hdfs dfs -test -e "$SRC"; then
    echo "Unexpected state: source still exists after rename" >&2
    exit 1
  fi
'
```

Afterward, run `hdfs dfs -ls -R /flight-delay/processed/flights_partitioned`, `hdfs dfs -count -h /flight-delay/processed/flights_partitioned`, and `hdfs fsck /flight-delay/processed/flights_partitioned -files -blocks -locations`. Confirm `_SUCCESS`, 162 partition directories and Parquet files, expected byte/row totals, and no missing or corrupt blocks. Repeat the Spark validation below against the production URI. If rename fails or leaves an unexpected path state, stop, preserve both paths, collect read-only listings and NameNode/HDFS status, and request direction; do not retry, overwrite, or clean up automatically.

**Phase 4 result:** The guarded rename completed. The staging path is absent and the production path contains the promoted dataset. Spark read validation passed with 5,819,079 rows, the exact 44-field schema, 162 airline/month keys, 162 nonempty Parquet files, `_SUCCESS`, and no temporary output. HDFS fsck reported the production namespace healthy with zero missing or corrupt blocks. Evidence is in `/home/hp/flight-delay-recovery/phase4-production-hive-registration-20261123T2145Z/`.

## Curated Hive schema and registration (not executed)

The physical output has 44 fields. Hive's ordinary columns must exclude the two directory-derived partition columns; declare `airline` and `month` once in `PARTITIONED BY`, in that order. The expected directory layout is `airline=<value>/month=<integer>/part-*.parquet`.

```sql
CREATE EXTERNAL TABLE flight_delay.curated_flights (
  year INT,
  day INT,
  day_of_week INT,
  flight_number INT,
  tail_number STRING,
  origin_airport STRING,
  destination_airport STRING,
  scheduled_departure INT,
  departure_time INT,
  departure_delay INT,
  taxi_out INT,
  wheels_off INT,
  scheduled_time INT,
  elapsed_time INT,
  air_time INT,
  distance INT,
  wheels_on INT,
  taxi_in INT,
  scheduled_arrival INT,
  arrival_time INT,
  arrival_delay INT,
  diverted INT,
  cancelled INT,
  cancellation_reason STRING,
  air_system_delay INT,
  security_delay INT,
  airline_delay INT,
  late_aircraft_delay INT,
  weather_delay INT,
  invalid_numeric_fields ARRAY<STRING>,
  invalid_numeric_field_count INT,
  has_invalid_numeric_fields BOOLEAN,
  flight_date DATE,
  is_valid_flight_date BOOLEAN,
  is_valid_scheduled_time BOOLEAN,
  scheduled_hour INT,
  scheduled_minute INT,
  has_valid_arrival_delay BOOLEAN,
  is_delay_rate_eligible BOOLEAN,
  is_delayed INT,
  is_valid_ml_predictors BOOLEAN,
  is_ml_eligible BOOLEAN
)
PARTITIONED BY (
  airline STRING,
  month INT
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/flight-delay/processed/flights_partitioned/';
```

Execute only after promotion approval and after confirming no table with this name has appeared. Do not add `IF NOT EXISTS`; a pre-existing object should stop the procedure for review. Following table creation, run the separate metastore partition-discovery DDL:

```sql
MSCK REPAIR TABLE flight_delay.curated_flights;
```

Both statements modify Hive metastore metadata and required the explicit Phase 4 authorization. They were executed successfully. The database existed. The DDL uses Hive-compatible external Parquet table syntax; `ARRAY<STRING>`, `DATE`, and `BOOLEAN` match the observed Parquet schema. Existing raw objects remain present and unchanged.

## Post-promotion validation queries (prepared, not run)

Run the following read-only checks after the table and partitions have been registered. Expected counts below are the independently calculated staging baseline and should match production exactly.

```sql
-- Registration, external location, Parquet format, and partition columns
DESCRIBE FORMATTED flight_delay.curated_flights;
SHOW PARTITIONS flight_delay.curated_flights;

-- Total rows
SELECT COUNT(*) AS total_rows
FROM flight_delay.curated_flights;
-- Expected: 5819079

-- Distinct partition combinations
SELECT COUNT(*) AS distinct_airline_months
FROM (
  SELECT airline, month
  FROM flight_delay.curated_flights
  GROUP BY airline, month
) p;
-- Expected: 162

-- Baseline data-quality, eligibility, and label counts
SELECT
  COUNT(*) AS total_rows,
  SUM(CASE WHEN NOT is_valid_flight_date THEN 1 ELSE 0 END) AS invalid_flight_dates,
  SUM(CASE WHEN NOT is_valid_scheduled_time THEN 1 ELSE 0 END) AS invalid_scheduled_times,
  SUM(invalid_numeric_field_count) AS invalid_numeric_field_occurrences,
  SUM(CASE WHEN cancelled = 1 THEN 1 ELSE 0 END) AS cancelled_rows,
  SUM(CASE WHEN diverted = 1 THEN 1 ELSE 0 END) AS diverted_rows,
  SUM(CASE WHEN arrival_delay IS NULL THEN 1 ELSE 0 END) AS missing_arrival_delay_rows,
  SUM(CASE WHEN is_delay_rate_eligible THEN 1 ELSE 0 END) AS delay_rate_eligible_rows,
  SUM(CASE WHEN is_ml_eligible THEN 1 ELSE 0 END) AS ml_eligible_rows,
  SUM(CASE WHEN is_delayed = 1 THEN 1 ELSE 0 END) AS delayed_rows,
  SUM(CASE WHEN is_delayed = 0 THEN 1 ELSE 0 END) AS non_delayed_rows
FROM flight_delay.curated_flights;
```

| Metric | Staging baseline |
|---|---:|
| Total rows | 5,819,079 |
| Invalid flight dates | 0 |
| Invalid scheduled times | 0 |
| Invalid numeric field occurrences | 5,703 |
| Cancelled rows | 89,884 |
| Diverted rows | 15,187 |
| Missing arrival delay | 105,071 |
| Delay-rate eligible rows | 5,714,008 |
| ML-eligible rows | 5,714,008 |
| Delayed rows (`is_delayed = 1`) | 1,023,498 |
| Non-delayed rows (`is_delayed = 0`) | 4,690,510 |

`SHOW PARTITIONS` should expose 162 partitions, matching `COUNT(DISTINCT airline, month)` as counted with the grouped subquery. Confirm `DESCRIBE FORMATTED` reports an external table, the exact production location, Parquet input/output format, and partition columns `airline` and `month`. Smoke-test nested and typed fields:

```sql
SELECT airline, month, flight_date, invalid_numeric_fields,
       is_delay_rate_eligible, is_delayed
FROM flight_delay.curated_flights
LIMIT 20;
```

Spark read compatibility can be checked with the same cluster's Spark session (after rename):

```python
path = "hdfs://namenode:9000/flight-delay/processed/flights_partitioned/"
df = spark.read.parquet(path)
assert df.count() == 5_819_079
assert len(df.schema.fields) == 44
assert df.select("airline", "month").distinct().count() == 162
df.select("airline", "month", "flight_date", "invalid_numeric_fields").limit(20).show(truncate=False)
```

The Phase 4 Spark SQL queries exercised the metastore table and partition discovery; the direct Spark Parquet read exercised schema and data access. Both matched the staging baseline. The deployed Compose stack has no HiveServer2 service/container and port 10000 is closed, so an independent HiveServer2 JDBC query could not be run. Spark SQL catalog queries against the remote Hive Metastore passed.

## Phase 4 execution results

- HDFS rename: completed; production exists and staging is absent.
- `CREATE EXTERNAL TABLE flight_delay.curated_flights`: completed and metadata verified as external Parquet at the production location, with 42 ordinary columns and 2 partition columns.
- `MSCK REPAIR TABLE flight_delay.curated_flights`: completed; 162 registered partitions exactly match the production files and source keys.
- Spark SQL validation: completed; row count, schema, partition keys, sample query, and all documented quality metrics match the baseline.
- HiveServer2 direct query: not available in the existing stack (no HiveServer2 service/container; port 10000 closed).
- HDFS replication risk remains: one live DataNode, target replication 3, 162 production blocks with one live replica. No replication or infrastructure changes were made.

The single-DataNode redundancy risk remains outstanding. No Git commit or push was made.
