# Flight Delay Prediction – Big Data Pipeline

End-to-end Big Data platform that ingests 5.8 million US flights (2015), stores them in a partitioned Hive warehouse, computes punctuality indicators with Spark SQL, predicts arrival delays with Spark MLlib, orchestrates everything with Apache Airflow and exposes the results in Apache Superset.

**Master 2 – DevOps & Cloud Computing** · Module: Architecture Big Data · Project 13
**Dataset:** [2015 Flight Delays and Cancellations](https://www.kaggle.com/datasets/usdot/flight-delays) (Kaggle, US DOT)

> **Status:** Historical project records document the curated Parquet deployment and five KPI datasets registered in Hive. The current Docker engine returned HTTP 500 during runtime verification, so HDFS and Hive state have not been rechecked in this session. Model selection and a reconstructed evaluation are documented, but no model is persisted. Airflow orchestration and the Superset dashboard have not been started. The quick start below remains a target procedure and is not validated end to end.

---

## Table of contents

1. [Objectives](#objectives)
2. [Architecture](#architecture)
3. [Technology stack](#technology-stack)
4. [Dataset](#dataset)
5. [Key design rules](#key-design-rules)
6. [Quick start](#quick-start)
7. [Services and ports](#services-and-ports)
8. [Pipeline (Airflow DAG)](#pipeline-airflow-dag)
9. [Dashboard](#dashboard)
10. [Repository structure](#repository-structure)
11. [Roadmap](#roadmap)
12. [Project status](#project-status)
13. [Troubleshooting](#troubleshooting)
14. [Limitations and future work](#limitations-and-future-work)
15. [Team](#team)

---

## Objectives

- Build a Hive data warehouse of historical flights, partitioned by airline and month.
- Identify delay factors: airline, airport, period (month, day, hour) and the delay causes supplied by the dataset.
- Predict whether a flight will arrive more than 15 minutes late, using only information available before departure.
- Orchestrate the whole chain as a scheduled pipeline with Airflow.
- Reproduce the full platform from a fresh clone with Docker Compose.

---

## Architecture

```text
 Kaggle CSV files
        |
        v
 HDFS  /flight-delay/raw   <- loaded by the ingestion pipeline
        |
        v
 Hive external tables (raw)
        |
        v
 Spark ETL (cleaning, typing)
        |
        v
 Hive external table  curated_flights
 (Parquet, PARTITIONED BY airline, month)
        |
        +-----------------------------+
        |                             |
        v                             v
 Spark SQL                       Spark MLlib
 airport joins + KPIs            binary classification
        |                             |
        v                             v
 Hive kpi_* tables               Hive model_metrics + model in HDFS
        |                             |
        +--------------+--------------+
                       |
                       v
               Apache Superset dashboard

 Apache Airflow orchestrates every step above as one scheduled DAG.
```

| Layer | Technology | Responsibility |
|---|---|---|
| Ingestion | HDFS + Airflow | Load the source CSV files into HDFS as a scheduled pipeline |
| Storage | Apache Hive | External tables; final table partitioned by airline and month |
| Processing | Spark SQL | Cleaning, airport joins, punctuality indicators |
| Analysis / ML | Spark MLlib | Binary classification: delayed / not delayed |
| Restitution | Apache Superset | Dashboard by airline, airport and period |
| Metadata | PostgreSQL | Hive metastore and Airflow metadata |
| Deployment | Docker Compose | Reproducible multi-container environment |

---

## Technology stack

> Versions are pinned and validated progressively through infrastructure and interoperability tests.

| Component | Tested version / status |
|---|---|
| Hadoop (HDFS) | 3.5.0 |
| Hive Standalone Metastore | 4.1.0 |
| Spark | 4.2.1 |
| PostgreSQL | 16 |
| Airflow | Not installed yet |
| Superset | Not installed yet |
| Docker Compose | v5.8.0 |

Compatibility policy:

- No `latest` image tags; Python dependencies are pinned.
- Spark and Hive share one metastore, and the Hive version is declared explicitly in the Spark configuration.
- Spark–Hive interoperability is tested (read and write in both directions) before any ETL job is written.

---

## Dataset

| File | Content |
|---|---|
| `flights.csv` | About 5.8 million flights: schedule, delays, cancellations and delay causes |
| `airlines.csv` | 14 airlines (IATA code and name) |
| `airports.csv` | Airport codes, names, cities and coordinates |

The files are **not** stored in Git. Download them from Kaggle and place them in `data/raw/` (see `data/README.md`).

Known data-quality points, handled in the Spark ETL and documented in the report:

- `ARRIVAL_DELAY` is missing for cancelled and diverted flights.
- The delay-cause columns are mostly null.
- Some airport codes in `flights.csv` are numeric and do not match `airports.csv` (LEFT JOIN, unmatched codes are counted).
- There is no unique flight identifier. An exact 31-column duplicate check is retained as a separate data-quality operation; the main ETL keeps every input row and does not run that check.

---

## Key design rules

**Definitions**

- Delayed = `ARRIVAL_DELAY > 15` minutes (label 1), otherwise label 0.
- Cancelled flights stay in the data and count in the cancellation rate; they are excluded from delay rates and from ML.
- Diverted flights and flights without arrival delay are excluded from ML.
- The model predicts **before departure**.

**Storage**

- Every Hive table that Spark reads or writes is **external** (managed Hive tables can be ACID, which Spark cannot reliably read).
- `curated_flights` is an external Parquet table at `processed/flights_partitioned`, partitioned by airline and month. The production dataset has 162 registered airline/month partitions.

**Indicators (Spark SQL)**

| Table | Granularity | Indicators |
|---|---|---|
| `kpi_airline` | Airline | Counts, eligible delay rate, cancellation/diversion rates, delay means |
| `kpi_airport` | Origin or destination airport | Separate role-specific performance with mapped airport references |
| `kpi_monthly` | Flight date year/month | Counts, rates, delay means and quality metrics |
| `kpi_hour` | Scheduled departure hour | Counts, rates, delay means and invalid-time group |
| `kpi_causes` | Delay cause | Cause information quality, positive-flight counts, minutes and share |

Delay rate uses `is_delay_rate_eligible`; cancellation and diversion rates use all source flights. Airport, average-delay, and cause-population definitions are documented in [Phase 5 analytics](docs/phase5-spark-sql-analytics.md).

**KPI deployment (2026-11-24):** The five validated Parquet datasets are deployed beneath hdfs://namenode:9000/flight-delay/analytics/ and registered as external Hive tables: flight_delay.kpi_airline (14 rows), kpi_airport (644), kpi_monthly (12), kpi_hour (24), and kpi_causes (5). Schemas and validation are documented in [Phase 5 analytics](docs/phase5-spark-sql-analytics.md). Query them through Spark SQL, for example SELECT * FROM flight_delay.kpi_airline;. The reviewed DDL is sql/analytics/register_kpis.sql. The HDFS parent is owned by hadoop with mode 755; writes use the existing hadoop HDFS identity for driver and executors. HDFS has one DataNode; KPI blocks remain under-replicated against target replication three.

**ETL row preservation and duplicate checks**

- The main ETL applies row-wise transformations and validates the source schema and expected source count. It compares the curated row count with the source row count before reporting success or writing.
- The source has 31 business columns and no natural unique ID. The ETL's `source_record_id` combines the stable input-file URI with a canonical full typed row and duplicate-occurrence ordinal; repeated rows are retained. Exact duplicate detection counts excess copies without removing rows and remains a separate quality check because it requires a full-row shuffle.
- Equal source and curated row counts detect a net count change, but do not prove row-by-row identity. The main ETL's row-wise transformations and lack of row filters or joins provide its row-preservation guarantee.
- A future Airflow DAG can orchestrate the duplicate-quality check as a separate task, independently of the main ETL.

**Running the flight ETL**

- `--shuffle-partitions` controls the keyed shuffle and defaults to `64` to reduce rows handled by each output task. The ETL caps the application at one executor core so the single 2.5 GiB worker does not run two executor tasks concurrently during the write.
- `--output-path` selects the HDFS Parquet destination. The current production dataset remains at `hdfs://namenode:9000/flight-delay/processed/flights_partitioned/`; the ETL default now targets the separate migration path `hdfs://namenode:9000/flight-delay/processed/flights_partitioned_source_id_v1/` because it adds `source_record_id`. Do not run the rebuild until the migration and destination are separately approved.
- `--app-name` sets the Spark application name and defaults to `FlightDelayETL`.
- The staging Parquet output was validated, promoted to production, and registered as external `curated_flights` with 162 partitions on 2026-11-23. The historical staging command below is an execution record, not a command to rerun. See the [production promotion and Hive plan](docs/phase3-production-promotion-hive-plan.md).

```bash
spark-submit jobs/etl/transform_flights.py \
  --write \
  --shuffle-partitions 64 \
  --app-name FlightDelayStageWrite-20261122T221134Z \
  --output-path hdfs://namenode:9000/flight-delay/processed/staging/flights_partitioned_first_write_20261122T221134Z/
```

> **Warning:** `--write` performs a real HDFS Parquet write. It refuses an existing target and uses `errorifexists`; it does not register a Hive table. Review the selected HDFS path and available capacity before running it.

**Machine learning (Spark MLlib only)**

- Features available before departure: airline, origin, destination, month, day, day of week, scheduled departure hour and minute, distance.
- **Leakage prevention:** `DEPARTURE_DELAY`, `ARRIVAL_DELAY`, `AIR_SYSTEM_DELAY`, `SECURITY_DELAY`, `AIRLINE_DELAY`, `LATE_AIRCRAFT_DELAY` and `WEATHER_DELAY` are never used as inputs.
- Pipeline: `StringIndexer` → `OneHotEncoder` → `VectorAssembler` → classifier.
- Models compared: Logistic Regression, Random Forest, Gradient-Boosted Trees.
- Class imbalance (about 18 % delayed) is handled; the decision threshold is chosen on validation data and the test set is used once.
- Metrics: ROC-AUC, PR-AUC, precision, recall, F1, confusion matrix, feature importance. Accuracy alone is not used.

---

## Quick start

Target procedure (validated at the end of the project).

**Prerequisites**

- Docker and Docker Compose v2
- 16 GB RAM recommended (8 GB minimum with a data sample) and 20 GB of free disk
- A Kaggle account to download the dataset

**Steps**

```bash
# 1. Clone
git clone <repository-url>
cd flight-delay-prediction

# 2. Configure
cp .env.example .env          # then edit the passwords

# 3. Add the dataset
#    place flights.csv, airlines.csv and airports.csv in data/raw/

# 4. Start the platform
docker compose up -d
./scripts/health-check.sh

# 5. Initialise HDFS
./scripts/init-hdfs.sh

# 6. Run the pipeline
#    open Airflow, enable and trigger the DAG "flight_delay_pipeline"

# 7. Open the dashboard in Superset
```

**Stopping and data safety**

```bash
docker compose stop          # stops the services and keeps the data
```

Never run `docker compose down -v`: it deletes the volumes (HDFS and metastore data).

---

## Services and ports

To be confirmed against `compose.yaml` once the stack is running.

| Service | URL / port |
|---|---|
| HDFS NameNode UI | http://localhost:9870 |
| HiveServer2 (Thrift) | localhost:10000 |
| Spark master UI | http://localhost:8080 |
| Airflow | http://localhost:8081 |
| Superset | http://localhost:8088 |

---

## Pipeline (Airflow DAG)

```text
check_files -> upload_to_hdfs -> quality_check -> create_hive_tables
  -> clean_flights -> flight_analytics -> train_model -> evaluate_model
  -> refresh_dashboard_tables
```

- Explicit dependencies: a failed task stops the downstream tasks.
- Retries, retry delays and execution timeouts are configured.
- Operations are idempotent (`overwrite`, `IF NOT EXISTS`).
- Configuration and credentials come from environment variables.
- The dataset is static (2015): the schedule represents **reprocessing** of the pipeline, not the arrival of new flights.

---

## Dashboard

Superset reads the Hive tables produced by Spark.

1. Delay rate and average delay by airline
2. Top 20 origin airports by delay rate
3. Monthly delay-rate trend
4. Delay rate by scheduled departure hour
5. Delay-cause distribution
6. Model metrics (ROC-AUC, PR-AUC, F1)
7. Feature importance

Filters: airline, month, airport. Screenshots will be added in `docs/screenshots/`.

---

## Repository structure

```text
flight-delay-prediction/
├── compose.yaml
├── .env.example
├── .gitignore
├── README.md
├── docker/            Dockerfiles for Airflow, Spark and Superset
├── config/            hadoop, hive, spark, superset configuration
├── data/              raw/ (not versioned) and README.md
├── dags/              flight_delay_pipeline.py
├── jobs/              common/, ingestion/, etl/, ml/
├── sql/               ddl/ and analytics/
├── scripts/           init-hdfs.sh, upload-data.sh, health-check.sh
├── tests/
└── docs/              architecture/, screenshots/, rapport/
```

HDFS layout:

```text
/flight-delay/
├── raw/
│   ├── flights/
│   ├── airlines/
│   └── airports/
├── reference/
│   ├── airport_id_mapping/
│   └── bts_master_coordinate/
├── processed/
├── models/
└── checkpoints/

/warehouse/tablespace/managed/hive/
```

The `processed`, `models` and `checkpoints` directories are prepared for upcoming phases.

---

## Roadmap

| Phase | Description |
|---|---|
| 0 | Environment preparation and technology decisions |
| 1 | Repository and project structure |
| 2 | Dataset acquisition and inspection |
| 3 | Docker infrastructure (HDFS, Hive, Spark, Airflow, Superset) |
| 4 | HDFS initialisation and data ingestion |
| 5 | Hive database and external tables |
| 6 | Spark–Hive interoperability test |
| 7 | Spark ETL and partitioned storage |
| 8 | Spark SQL analytics and KPIs |
| 9 | Spark MLlib classification |
| 10 | Airflow orchestration |
| 11 | Superset dashboard |
| 12 | Testing, documentation and final demonstration |

---

## Project status

Updated only after a component has been tested.

| Component | Status |
|---|---|
| Repository and structure | Completed |
| Architecture documentation | Completed |
| Dataset acquisition and inspection | Completed |
| HDFS infrastructure and initialization | Completed |
| Dataset upload to HDFS | Completed |
| PostgreSQL Hive Metastore | Completed |
| Hive raw external tables | Completed |
| Hive clean views | Completed |
| Spark infrastructure | Completed |
| Spark–Hive interoperability | Completed |
| Spark ETL and partitioned storage | Production Parquet validated; external Hive table and 162 partitions registered |
| Spark SQL joins and KPIs | Done in the documented 2026-11-24 deployment; live HDFS/Hive state not re-verified in this session |
| Spark MLlib | Model selection and reconstructed evaluation documented; model not persisted |
| Airflow orchestration | Not started |
| Superset dashboard | Not started |
| Final integration testing | Not started |

---

## Troubleshooting

| Problem | Likely cause and fix |
|---|---|
| Containers stop or restart (out of memory) | Lower the Spark driver and executor memory, run fewer services, test with a data sample |
| Spark cannot see the Hive tables | Check `hive-site.xml` in the Spark configuration, `enableHiveSupport()` and the metastore version setting |
| Spark cannot read a Hive table | The table is probably a managed ACID table: recreate it as an external table |
| `insertInto` fails on partitions | Put the partition columns last and enable dynamic partition mode |
| Many small files per partition | Repartition by airline and month before writing |
| Tree model fails on airport columns | Raise `maxBins` above the number of categories, or group rare airports |
| Superset cannot connect to Hive | Check `pyhive`, `thrift` and `thrift-sasl` in the Superset image, and that HiveServer2 listens on port 10000 |
| The model looks too good | Look for a leakage column among the features |

---

## Limitations and future work

**Limitations**

- Historical data from 2015 only; no real-time ingestion.
- No real weather observations: weather is analysed only through the supplied `WEATHER_DELAY` field and time patterns.
- Predictions use only pre-departure information, which limits accuracy.
- Historical patterns may not reflect current airline operations.

**Future work**

- Real-time flight ingestion and external weather data.
- Historical airport and airline performance features.
- Model calibration, monitoring and automated retraining.

---

## Team

Master 2 DevOps & Cloud Computing – Module Architecture Big Data.



Dataset license and terms: see the Kaggle dataset page.
