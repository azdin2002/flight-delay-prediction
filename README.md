# Flight Delay Prediction – Big Data Pipeline

End-to-end Big Data platform for Project 13 (Master 2 DevOps & Cloud Computing, module *Architecture Big Data*). It loads 5.8 million US flights (2015) into HDFS, stores them in a Hive table partitioned by airline and month, computes punctuality indicators with Spark SQL, predicts arrival delays with Spark MLlib, orchestrates ingestion and validation with Apache Airflow, and shows the results in an Apache Superset dashboard.

> **Status (verified 2026-11-28):** every layer of the required architecture runs and has been checked on the real data. Details and limits are listed in [Limitations](#limitations).

## Contents

1. [Architecture](#architecture)
2. [Verified results](#verified-results)
3. [Technology stack](#technology-stack)
4. [Services and ports](#services-and-ports)
5. [Quick start](#quick-start)
6. [Airflow pipeline](#airflow-pipeline)
7. [Superset dashboard](#superset-dashboard)
8. [Rebuilding the outputs](#rebuilding-the-outputs)
9. [Design rules](#design-rules)
10. [Repository structure](#repository-structure)
11. [Limitations](#limitations)
12. [Troubleshooting](#troubleshooting)
13. [Team](#team)

## Architecture

```text
 data/raw/*.csv ──► Airflow (WebHDFS upload, checks) ──► HDFS /flight-delay/raw
                                                            │
                                  Spark ETL (jobs/etl) ◄────┘
                                        │
                      curated Parquet, Hive table partitioned by airline and month
                                        │
              ┌─────────────────────────┴──────────────────────────┐
     Spark SQL KPIs (jobs/analytics)                  Spark MLlib (jobs/ml)
     join with airports, 5 KPI tables                 decision tree, 5 ML tables
              └─────────────────────────┬──────────────────────────┘
                                 Hive external tables (database flight_delay)
                                        │
                          Spark Thrift Server (port 10000, internal)
                                        │
                              Apache Superset dashboard
```

All Spark jobs read and write HDFS through the Hive metastore. Spark runs in standalone mode (no YARN).

## Verified results

| Item | Value |
|---|---|
| Dataset | Kaggle "2015 Flight Delays and Cancellations" (US DOT), 5,819,079 flights |
| Curated table | `flight_delay.curated_flights`, 162 partitions (airline × month) |
| Eligible for delay rate and ML | 5,714,008 flights; 1,023,498 delayed (17.91 %) |
| Delay definition | arrival delay > 15 minutes; cancelled, diverted and missing-delay flights are excluded from delay rates and ML |
| KPI tables | `kpi_airline` 14, `kpi_airport` 644, `kpi_monthly` 12, `kpi_hour` 24, `kpi_causes` 5 rows |
| Selected model | `decision_tree_balanced_d6` (Spark MLlib, depth 6, class weights, threshold 0.45) |
| Split | chronological: train Jan–Aug, validation Sep–Oct, test Nov–Dec (932,084 flights) |
| Test metrics | ROC-AUC 0.577, PR-AUC 0.213, precision 0.219, recall 0.603, F1 0.321 |
| Test confusion (TN/FP/FN/TP) | 424,808 / 346,387 / 63,959 / 96,930 |
| Most important feature | `scheduled_hour` (importance 0.697), then `airline` (0.194) |
| HDFS | 1 NameNode, 1 DataNode, replication 1; `fsck /flight-delay` HEALTHY |
| Hive database `flight_delay` | 21 tables, all read and written by Spark as EXTERNAL tables |
| Unit tests | 70 tests pass in an isolated container |

The model only uses information known before departure (airline, airports, date, scheduled hour, distance). Actual delays and delay-cause columns are never features (no leakage). With these features the discrimination is modest (ROC-AUC 0.577); the result is reported as is.

## Technology stack

| Layer | Tool | Version |
|---|---|---|
| Storage | HDFS (Hadoop) | 3.5.0 |
| Catalog | Hive Metastore (standalone, PostgreSQL 16 backend) | 4.1.0 |
| Processing and ML | Apache Spark (standalone), `pyspark.ml` | 4.2.1 (Java 17, Python 3.10) |
| SQL access | Spark Thrift Server | Spark 4.2.1 |
| Orchestration | Apache Airflow (SequentialExecutor, SQLite) | 2.11.2 |
| Dashboard | Apache Superset (PyHive, SQLite metadata) | 6.1.0 |
| Deployment | Docker Compose on the native Docker engine in WSL2 Ubuntu 24.04 | Docker 29.1.3 |

## Services and ports

All ports are bound to `127.0.0.1`.

| Service | URL / port | Started by |
|---|---|---|
| HDFS NameNode UI | http://localhost:9870 (HDFS RPC 9000) | `docker compose up -d` |
| Spark master UI | http://localhost:8080 (cluster port 7077) | `docker compose up -d` |
| Spark worker UI | http://localhost:8081 | `docker compose up -d` |
| Hive Metastore | 9083 | `docker compose up -d` |
| PostgreSQL | 5432 | `docker compose up -d` |
| Spark Thrift Server | 10000, **internal network only** | `docker compose up -d` |
| Superset | http://localhost:8088 | profile `dashboard` |
| Airflow | http://localhost:8085 | profile `orchestration` |

## Quick start

Requirements: Docker and Docker Compose v2, about 10 GiB of RAM available to the Docker engine.

```bash
git clone git@github.com:azdin2002/flight-delay-prediction.git
cd flight-delay-prediction
cp .env.example .env     # then fill in every empty value (see below)
# place flights.csv, airlines.csv and airports.csv in data/raw/
docker compose up -d     # seven core services
```

Values to set in `.env`: the PostgreSQL credentials, `SUPERSET_SECRET_KEY`, `SUPERSET_ADMIN_USER`, `SUPERSET_ADMIN_PASSWORD`, `AIRFLOW_SECRET_KEY`, `AIRFLOW_FERNET_KEY`, `AIRFLOW_ADMIN_USER`, `AIRFLOW_ADMIN_PASSWORD`. Generate keys and passwords yourself and never commit `.env`.

On a **fresh machine with no local images**, `docker compose up -d` pulls the published images but cannot build the three local ones unless a `build:` section is present (it is). Build them explicitly before using any command that contains `--no-build --pull never` (the pipeline runner and the checks below use those flags):

```bash
python3 scripts/check_images.py        # prints missing images and exit 1 if any
docker compose build spark-master     # builds flight-prediction-spark:4.2.1
docker compose build superset         # builds flight-prediction-superset:6.1.0
docker compose build airflow          # FROM flight-prediction-spark, so build after spark
docker compose up -d                  # then start the seven core services
```

`check_images.py` is read-only and never pulls or builds. The first Spark job on a new machine resolves about 385 MB of Hive/Maven jars from Maven Central into the persistent Ivy volume, so internet access is needed once; subsequent jobs reuse the cache.

The first start of the Thrift Server downloads the Hive client jars through Maven and takes several minutes; later starts take about 20 seconds.

Superset and Airflow are **on demand** and run **one at a time**, only when no heavy Spark job is running (the memory budget does not allow everything at once):

```bash
docker compose --profile dashboard up -d --no-deps superset         # http://localhost:8088
docker compose stop superset

docker compose --profile orchestration up -d --no-deps airflow      # http://localhost:8085
docker compose stop airflow
```

Never run `docker compose down -v`: it deletes the HDFS and metastore volumes.

## Airflow pipeline

DAG `flight_delay_pipeline` (`dags/flight_delay_pipeline.py`, schedule `@weekly`, `catchup=False`, one task at a time):

| # | Task | What it does |
|---|---|---|
| 1 | `check_files` | Local CSV and reference files exist; `flights.csv` has the expected size |
| 2 | `upload_to_hdfs` | WebHDFS upload; a file already in HDFS with the same size is skipped; a different size fails; nothing is ever overwritten |
| 3 | `quality_check` | Streams the local CSVs and checks row counts (5,819,079 flights) and header columns |
| 4 | `ensure_hive` | Creates the database if missing, `MSCK REPAIR TABLE curated_flights`, checks 21 tables and 162 partitions |
| 5 | `validate_curated_and_kpis` | Re-checks curated row count, the five KPI tables and the delayed / eligible totals |
| 6 | `validate_ml_outputs` | Re-checks the ML tables, the confusion matrix, the feature-importance sum and the persisted model manifest |

Trigger it from the UI or with:

```bash
docker exec flight-prediction-airflow airflow dags trigger flight_delay_pipeline
```

The run parameter `upload_missing` (default `false`) lets the DAG upload files that are missing in HDFS. A verified run takes about 45 seconds (6 tasks green, run `manual__2026-11-28T16:34:34+00:00`, screenshots in `docs/screenshots/airflow_*.png`).

**Design choice:** the DAG orchestrates ingestion, Hive registration and validation. It does not recompute the heavy Spark jobs (ETL, KPIs, model training): those were run once, wrote their outputs with `errorifexists`, and are kept as reproducible scripts (see [Rebuilding the outputs](#rebuilding-the-outputs)).

## Superset dashboard

Dashboard **Flight Delay Punctuality 2015**: 12 charts on two tabs and three native filters.

- **Punctuality tab:** overall delay rate, flights analysed, delay rate and average arrival delay by airline, top 10 origin airports, monthly delay and cancellation rate, delay rate by scheduled hour, share of delay minutes by cause.
- **Model tab:** model comparison, test confusion matrix, feature importance, predicted vs actual delay rate by airline (Nov–Dec). The predicted share is the share of flights flagged at threshold 0.45 with balanced class weights; it is not a calibrated probability.
- **Filters:** Airline, Month, Airport.

Database connection in Superset: `hive://hadoop@spark-thrift:10000/flight_delay?auth=NONE`. The nine datasets are created by `scripts/provision_superset_datasets.py`. The dashboard export is in `dashboards/flight_delay_dashboard_export.zip` and screenshots are in `docs/screenshots/`. Re-importing the export on a fresh Superset has not been tested.

## Run the pipeline

`scripts/run_pipeline.sh` drives the chain from HDFS directories to the Superset dashboard. It never deletes, overwrites or force-writes: each step checks current state first, skips a step whose outputs already match the expected counts, and stops with a clear message on a partial or unexpected state. It resolves the Docker engine and the seven `flight-prediction-*` containers at runtime (no hardcoded engine ID), applies a 2.5 GiB `MemAvailable` gate before each Spark job, runs Spark jobs one at a time in a disposable client with a 1.5 GiB cap, and writes logs under `logs/` (git-ignored).

The HDFS step creates all production zones (`raw`, `reference`, `processed`, `analytics`, `models`, `checkpoints`) and, with `--demo`, the `/flight-delay/demo` tree. It uses `mkdir -p` and chowns only directories it created or that are empty to `hadoop:supergroup`, the owner used by the production zones. Production Spark jobs write as HDFS user `hadoop` via `HADOOP_USER_NAME=hadoop` (documented in `docs/phase5-spark-sql-analytics.md` and `docs/phase7-machine-learning.md`); the disposable client sets the same variable. Changing ownership alone does not give the container's `spark` OS user write access.

The disposable client mounts the persistent `flight_prediction_spark_ivy` volume read-write at `/opt/spark/.home/.ivy2.5.2`, the same path used by `spark-master`, so Spark jars are downloaded only once per machine. On a **new machine** the first Spark job resolves about 385 MB from Maven Central and therefore needs internet access; later runs reuse the volume.

It also mounts `docker/spark/conf/hdfs-site.xml` and `docker/spark/conf/spark-defaults.conf` read-only at the same paths as `spark-master`. Both set HDFS replication to **1**, so Parquet written by runner jobs does not become under-replicated on the single-DataNode test cluster.

After a WSL restart, `bash scripts/cold_start.sh` waits up to five minutes for the core containers to be healthy and HDFS safe mode to be OFF, then prints a short status table; add `--verify` to also run the four-minute read-only check.

```bash
bash scripts/cold_start.sh                  # wait for a healthy cold start
bash scripts/run_pipeline.sh --dry-run      # print planned steps only
bash scripts/run_pipeline.sh --verify-only  # read-only counts and checks
bash scripts/run_pipeline.sh                # execute missing steps only
bash scripts/run_pipeline.sh --demo         # small demo database and paths
```

Verified on this stack (2026-12-13):

- `bash scripts/run_pipeline.sh --dry-run` — **VERIFIED**: prints the planned steps/commands in under a second without starting Spark jobs or running count queries.
- `bash scripts/cold_start.sh` — **VERIFIED**: printed the status table on the running stack and reported `cold start READY` without writes.
- `bash scripts/run_pipeline.sh --verify-only` — **VERIFIED**: same counts, no writes, non-zero exit on any mismatch.
- Engine gate and memory gate — **VERIFIED**: the script printed the runtime engine ID and `MemAvailable` above the 2.5 GiB threshold.

Demo mode

`--demo` builds a deterministic extract from `data/raw/flights.csv` with `scripts/demo_extract.py`: month 11, airlines AA, DL and WN only. The extract, its line count and its SHA256 are written under `/tmp/flight-delay-demo/`; `--expected-rows` is derived as `lines - header`. It writes only to `/tmp/flight-delay-demo/`, `/flight-delay/demo/**` and the Hive database `flight_delay_demo`; production paths and tables are never write targets. ML is excluded.

```bash
bash scripts/run_pipeline.sh --demo --dry-run   # planned demo steps only
bash scripts/run_pipeline.sh --demo             # execute missing demo steps
```

Expected demo results (not yet tested at the time of writing): 250,144 extract rows plus header (about 25 MB), 250,144 rows in `flight_delay_demo.flights_demo` and `curated_flights_demo` (3 partitions AA/11, DL/11, WN/11), `kpi_airline_demo` 3 rows, `kpi_monthly_demo` 1 row, `kpi_hour_demo` at most 24 rows, `kpi_causes_demo` 5 rows, plus `kpi_airport_demo` to be measured.

Not yet tested on a clean machine:

- Execute mode without a flag (write steps were not run).
- `--demo` mode (no demo HDFS or Hive write was performed).
- Superset import and publish from the runner (the container is stopped; import was not re-run).
- A fresh clone of this repository reaching a populated dashboard.

Superset import uses the committed export, which carries stable UUIDs. Superset 6.1.0's importer rejects an existing UUID unless `overwrite=true` is passed, so a second import does **not** create duplicates; it fails validation instead. Publish is still a UI action or an API `published: true` update and was not applied.

## Rebuilding the outputs

The curated table, KPI tables and model already exist in HDFS. The jobs below create them from the raw data. They never overwrite: an existing output path makes them fail (`errorifexists`), so write to a new path or keep the old one.

- ETL: `jobs/etl/transform_flights.py --write [--output-path <hdfs path>]` (`--dry-run` validates without writing).
- KPIs: `jobs/analytics/build_kpis.py --write [--outputs kpi_airline ...] [--base-path <hdfs path>]` (read-only validation without `--write`).
- Model: `jobs/ml/stage2_persist.py` (modes `smoke`, `dry-run`, `train-write`, `evaluate`, `write-tables`; required `--run-id`; options `--report` default `docs/training_report.json`, `--eval-json`, `--write`; without `--write` nothing is persisted) trains with `pyspark.ml`, persists the pipeline to `/flight-delay/models/arrival_delay_pipeline/v1` and writes the five ML tables.

The curated table, KPI tables and model already exist in HDFS and are the ones used by the dashboard and the Airflow checks. They were produced once by the jobs above. The launch commands used at that time are recorded in `docs/phase5-spark-sql-analytics.md` (KPIs) and `docs/phase7-machine-learning.md` (model experiments). They are historical: they were not re-run during the final verification, the experiment script refuses to overwrite its report, and no launch command is documented for the ETL job or for `stage2_persist.py`. Running a heavy job again needs a new output path and enough free memory, and must not be done inside the 512 MiB `spark-master` container.

## Design rules

- Delayed = arrival delay > 15 minutes. Cancelled flights stay in the data and count in the cancellation rate only.
- Every table written by Spark is an EXTERNAL Hive table; first writes use `errorifexists`, then staging, validation and promotion by rename.
- Hive metastore jars come from Maven (`spark.sql.hive.metastore.jars=maven`).
- Final models use `pyspark.ml`; scikit-learn and Hive SQL were used for exploration only.
- Reference CSVs under `data/reference/` are kept byte-identical (`.gitattributes` marks them `-text`).

## Repository structure

```text
compose.yaml        Docker Compose project (7 core services + profiles dashboard, orchestration)
config/             Hadoop, Hive and Spark configuration
dags/               Airflow DAG
dashboards/         Superset dashboard export
data/raw/           Source CSV files (git-ignored)
data/reference/     Airport reference files
docker/             Dockerfiles: spark, hive, airflow, superset
docs/               Phase notes, report, screenshots
jobs/etl|analytics|ml/   Spark jobs
scripts/            Hive setup, validation and Superset provisioning scripts
tests/              Unit tests (70)
```

## Limitations

- **Model quality:** ROC-AUC 0.577 on the test period with pre-departure features only. There is no weather data.
- **No redundancy:** one DataNode with replication 1; a lost volume means lost data. Backups of the HDFS metadata and the metastore are kept in `backups/` (git-ignored, same physical disk).
- **Thrift Server has no authentication:** every query runs as the HDFS user `hadoop`. Port 10000 is not published outside the Docker network, and a narrow HDFS proxy-user rule only allows `hadoop` from the project subnet. Acceptable for public data in a course project; a real deployment would add Hive or LDAP authentication.
- **Airflow:** SQLite metadata with a sequential executor. Do not run commands that write to the Airflow database (for example `airflow tasks test`) while a run is active: it stopped the scheduler once. The fresh-upload path of `upload_to_hdfs` was tested on a small file only; the 592 MB `flights.csv` was verified by size match.
- **Memory budget:** the container limits leave no room for Superset and Airflow at the same time as heavy Spark jobs, so they run on demand.
- **Spark Thrift Server restarted once** without an identified cause (clean exit, not out-of-memory); it recovered by itself.

## Troubleshooting

| Symptom | Check |
|---|---|
| NameNode or DataNode cannot resolve each other after a WSL restart | `docker inspect -f '{{json .NetworkSettings.Networks}}' flight-prediction-namenode`; `{}` means the container lost its network. Recreate only that service with `docker compose up -d --no-deps --force-recreate namenode` (then `datanode`). Data is kept. |
| "Safe mode is ON" or "Connection refused" right after a start | Wait one to two minutes; safe mode ends by itself (about 35 s) |
| WSL stops by itself when idle | Keep a terminal open running `wsl -d Ubuntu -e sleep infinity` while working (a workaround for a suspected idle shutdown, not proven) |
| Superset cannot reach Hive | The Thrift Server must be healthy; the URI is `hive://hadoop@spark-thrift:10000/flight_delay?auth=NONE` |
| Airflow health shows scheduler unhealthy | `docker compose --profile orchestration restart airflow` (the state is on a volume) |

## Team

- Azzeddine Salmoun
- Wail Chairi Mahjor
- Zakaria Mouada

Supervisor: Essaid EL HAJI
