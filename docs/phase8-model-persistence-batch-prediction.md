# Phase 8 — Model Persistence and Batch Prediction

**Implementation status (2026-11-26):** The ETL derives a deterministic `source_record_id` from raw-file provenance and the complete typed source row, preserving exact duplicate source rows with an occurrence ordinal. This changes the curated schema and requires a controlled historical rebuild into a new versioned path. Existing curated data has not been rewritten or inspected in this task and must be treated as lacking the ID. Isolated synthetic validation now passes in the pinned Spark 4.2.1 image, but production readiness is still blocked on a historical rebuild and approved Hive migration. No model has been refit or persisted, no predictions have been produced, no prediction batch has been promoted, and Hive has not been changed. All operational steps remain separately gated.

## Architecture and evidence

The selected artifact is the reconstructed model `arrival_delay_pipeline/reconstructed_v1_20261125`: balanced Spark MLlib Decision Tree, `maxDepth=6`, `maxBins=32`, `minInstancesPerNode=100`, `seed=20261124`, `weightCol=class_weight`, with threshold `0.45`. The threshold and selection evidence come from the original validation report; test metrics in the manifest are copied from the preserved reconstructed-evaluation report and remain labelled as reconstructed-model metrics. They are not the original fitted model's metrics.

The Stage B adapter (`jobs/ml/model_manifest.py`) reads and hashes the two local JSON reports, verifies the selected candidate and validation ranking, parameter and period agreement, weighting strategy, split counts, metric rows and confusion matrix, and the original/reconstructed evaluation distinction. It returns a normalized object and a schema-versioned manifest. Runtime versions absent from the reports are not inferred. The persistence entrypoint may add versions from its actual runtime and a creation timestamp.

Training and inference reuse `jobs/ml/feature_pipeline.py` and the ETL allowlist. Categorical encoders, numeric assembly and scaling are fitted on January–August training rows only. Inference uses `is_valid_ml_predictors`, then the nine pre-departure columns: airline, origin, destination, month, day, day of week, scheduled hour, scheduled minute, and distance. Date is only a split/filter field. Outcome, cancellation/diversion, actual-time, taxi, wheels-on/off and delay-cause fields are excluded.

## Model artifact and persistence

The artifact is a Spark ML `PipelineModel`, including seven fitted preprocessing stages and the fitted Decision Tree classifier. The threshold is outside Spark's classifier and comes from `_MODEL_MANIFEST.json` at inference. The immutable HDFS destination is:

```text
hdfs://namenode:9000/flight-delay/models/arrival_delay_pipeline/reconstructed_v1_20261125
```

Persistence takes a previously fitted local model. It does not fit a model. `refit_selected_tree.py` is a separate training-only command for approval gate A; it filters physical month partitions 1–8 and the January–August dates, then writes a local model. It never selects candidates or scores validation/test. The report adapter runs before Spark is created, so inconsistent or missing reports fail before a data read or fit.

`persist_model.py` validates the manifest and all exposed classifier parameters, checks the seven preprocessing stages and their feature inputs, checks that the final stage is a fitted Decision Tree, refuses a non-versioned or existing target, and writes to a unique sibling `_staging` path. It records report hashes, manifest schema, model identity, runtime versions when available, UTC creation time, artifact inventory and reload-validation evidence. It reloads the complete pipeline and compares probabilities and predictions on a deterministic sample from the September–October validation period. Only a successful validation is promoted by same-filesystem HDFS rename. Failures leave the unique staging path for inspection; nothing is automatically deleted.

## Batch prediction

`predict_flights.py` requires explicit `--start-date`, `--end-date`, `--model-version`, and `--batch-id`. It validates the date range before Spark starts, rejects overlap with November–December 2015, and does not accept a threshold override. It loads the model and threshold from the version manifest. The existing month-partitioned curated source is rejected for requested month 11 or 12 because those physical partitions contain the reserved test data. For eligible ranges, it filters dates and month partitions before feature preparation.

The output schema preserves `source_record_id`, date, scheduled departure, airline, flight number, tail number, origin, destination, predicted label, delay probability, threshold, model version, batch ID, and prediction timestamp. `batch_id`, `model_version`, `flight_year`, and `flight_month` are Hive partition columns and are not duplicated in Parquet files. Invalid predictor rows are counted as rejected. Predictions are checked for count reconciliation, null/out-of-range probabilities, threshold/version consistency, and identity collisions.

### Source identity and ETL migration

The source CSV schema has 31 business columns and no source record identifier. The raw Hive table and typed `flight_delay.flights` view expose those fields, but no CSV byte offset or physical row locator. A natural flight key is not assumed unique. The ETL now uses Spark's `input_file_name()` as provenance, serializes every typed source column in schema order with explicit nulls, hashes the URI and canonical row with SHA-256, and appends an ordinal within each identical `(source URI, row hash)` group. It preserves all rows and fails the ETL integrity check for null or duplicate IDs. The `srcv1:` prefix identifies this ID scheme.

For an unchanged source file at the same URI, reprocessing reproduces the same set of IDs, including a distinct ordinal for every exact duplicate. Identical physical duplicate copies have no distinguishing source locator, so the particular copy-to-ordinal assignment cannot be guaranteed; the stable identity is the duplicate occurrence set. Moving or renaming a source file changes IDs. If stable identity must follow physical copies across relocation or distinguish identical copies individually, ingestion must first record a durable byte offset/record ordinal alongside each CSV row. No non-deterministic Spark-generated ID is used, and duplicates are never silently removed.

The current curated dataset predates this column and must be rebuilt from raw source into the new path `hdfs://namenode:9000/flight-delay/processed/flights_partitioned_source_id_v1/`. This is a controlled historical migration: confirm the source file paths are stable, build into the absent versioned destination, validate count/null/duplicate ID invariants, then separately approve any Hive table location/schema migration. This task neither reads nor rewrites production HDFS data and does not change Hive. Until that rebuild and catalog migration are approved and verified, the current production curated dataset is not ready for prediction.

`predict_flights.py` requires `source_record_id`, checks it for nulls and duplicates before model scoring, permits repeated natural flight keys when record IDs differ, carries IDs through the inference feature projection, and includes them in prediction rows. Its default input is the future versioned curated path above. It continues to reject November–December 2015 ranges before Spark starts and uses only the threshold in the validated model manifest. The feature projection retains only ETL-authorized pre-departure predictors plus ID/output context; outcome and post-departure columns are not passed to the classifier.

## HDFS batch layout and recovery

Final data is rooted at:

```text
hdfs://namenode:9000/flight-delay/predictions/arrival_delay/
  batch_id=<batch-id>/
    _SUCCESS
    _BATCH_MANIFEST.json
    model_version=<model-version>/
      flight_year=<YYYY>/
        flight_month=<MM>/part-*.parquet
```

Each run gets a unique staging sibling under `_staging/`. The staging command validates the Parquet schema, partition values, `_SUCCESS`, Parquet file inventory, probability/threshold/version fields, identity, and row count, then writes `_BATCH_MANIFEST.json`. It checks promoted manifests and rejects overlapping periods for the same model version. Serialize batch staging and promotion; simultaneous overlapping requests are not supported. Staging does not promote. A separately gated promotion command rereads the manifest and staged Parquet, repeats validation, refuses an existing or overlapping batch path, then atomically renames the staging batch. A failure leaves staging intact for review. Retry with a new batch ID only after resolving the failure; never overwrite a batch.

The batch manifest records source path, model version, date range, input/valid/rejected/written counts, schema, partition inventory, output path and UTC creation time. Its partition records are the sole source for Hive registration.

## Hive integration

`sql/ml/register_predictions.sql` defines external table `flight_delay.arrival_delay_predictions` at the predictions root. Its physical columns match the Parquet schema, and its partitions are `batch_id`, `model_version`, `flight_year`, and `flight_month`. The DDL deliberately has no `IF NOT EXISTS` or replacement clause: inspect any existing table and its schema/location first. Do not use `MSCK REPAIR TABLE`.

`jobs/ml/plan_hive_registration.py` prints explicit partition DDL from a validated batch manifest and a read-only snapshot of existing partition locations. Matching existing locations are skipped; conflicting locations fail. Only partitions explicitly listed in the manifest are considered. It does not connect to Hive or execute SQL. The DDL includes commented validation queries for total/by-batch/by-model/by-month counts, nulls, probability range, threshold and duplicate IDs.

## Resources and failure recovery

Current project configuration caps the Spark master at 512 MiB and has one worker with two advertised cores and 2 GiB Spark memory; prior Phase 7 runs used one 768 MiB executor/core and 16 shuffle partitions. Keep the existing configuration. Use the disposable Spark 4.2.1 client environment used for Phase 7, with a 768 MiB driver/executor and one application core. Confirm client, worker and HDFS free space before approval; the model and output sizes have not been measured. HDFS has one DataNode and replication factor one, so staged artifacts are not highly available. Do not alter replication or permissions in this phase.

All persistent writes are fail-closed, use `HADOOP_USER_NAME=hadoop`, require explicit CLI approval flags, refuse existing targets and use unique staging locations. Preserve Spark logs and returned manifests. Do not automatically clean failed staging data; recovery requires inspecting the preserved stage and a separately approved cleanup decision.

## Tests and local Spark 4.2.1 validation status

Validation used the existing pinned image `flight-prediction-spark:4.2.1` (`linux/amd64`, image ID `sha256:3c07dc72cc16a66fd268f7c63d9ede225bb3142ff0bb7cb470bedad199f43d08`), based on Apache Spark `4.2.1-scala2.13-java17-python3-ubuntu`. Its runtime reported Spark 4.2.1, Python 3.10.12, Java 17.0.20.1, NumPy 1.26.4 and Scala 2.13.18. A no-network, read-only repository mount and temporary scratch directories isolated each disposable container; Spark ran only as `local[2]`, with an in-memory catalog, empty temporary Spark/Hadoop config directories, and no HDFS/Hive/PostgreSQL connection. Containers were limited to 4 CPUs and 5 GiB memory. No Compose command or project service operation was used.

The full unittest discovery run passed **49 tests** in 70.415 seconds. This includes ETL source identity, duplicate/null rejection, deterministic IDs across reordered inputs and fresh sessions, CSV file provenance, feature eligibility/leakage checks, local Parquet readback, prediction ID preservation, manifest-threshold enforcement, and rejection of the reserved November–December period before DataFrame access. A focused runtime test confirmed PySpark 4.2.1 and NumPy 1.26.4 import on both the driver and local Python workers. The 21 pure contract/manifest/storage tests also passed (9 manifest, 5 prediction contract, 7 prediction storage). The prediction unit fixture fits and scores only a tiny synthetic model; no selected Phase 7 model was trained or evaluated.

The first isolated Parquet attempt failed because the native Snappy library could not be mapped from a non-executable temporary filesystem. The retry explicitly mounted only the container scratch filesystem with `exec`; Parquet round trips then passed. One ordering-dependent test assertion was corrected to compare its collected results independent of Spark shuffle order. Neither issue required an infrastructure or production-data change.

`tests/benchmark_source_record_id.py` was run with generated January–October-only synthetic rows, local temporary Parquet paths, and the pre-ID ETL source as a baseline. Each size included 5% deliberately duplicated records. The benchmark checks ID uniqueness and Parquet readback; at 10,000 rows it also compares full business output with the baseline using multiset equality. Timings are elapsed seconds in this isolated 4-CPU/5-GiB container; peak memory is the container cgroup peak. `etl transform + quality` includes ID generation and the quality aggregation. The Parquet write reruns the non-cached ETL lineage as the production ETL write path does.

| Input rows | Duplicate excess rows | Source / identity window partitions | Hash generation + aggregation (s) | ID window + uniqueness check (s) | Current ETL transform + quality (s) | Legacy ETL transform + quality (s) | Parquet write (s) | Current ETL + Parquet (s) | Container peak memory | Eligible rows |
| ---: | ---: | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10,000 | 500 | 4 / 8 | 1.292 | 0.985 | 3.729 | 1.497 | 2.660 | 6.389 | 0.88 GiB | 9,900 |
| 100,000 | 5,000 | 4 / 8 | 1.448 | 2.155 | 4.072 | 2.238 | 5.348 | 9.420 | 1.24 GiB | 99,009 |
| 500,000 | 25,000 | 4 / 8 | 3.543 | 4.930 | 5.033 | 2.830 | 7.101 | 12.134 | 1.83 GiB | 495,049 |

At every size, curated and Parquet readback row counts matched; IDs were non-null and distinct, with string schema. Current and legacy ETL row counts and eligibility counts agreed at all sizes; 10,000-row business outputs were also multiset-equal. The benchmark is synthetic and uses more resources than the configured project executor. It does not establish runtime or memory behavior for the 5,819,079-row source on the current 768-MiB single-executor setup; a representative-scale benchmark or resource-approved ETL run is still needed before production readiness. HDFS/Hive storage behavior remains untested against a disposable namespace.

## Approval gates and prepared commands

The following command bodies are for a disposable client with the repository mounted at `/workspace`, reports at `/artifacts`, Spark 4.2.1, Python 3.10, one 768 MiB executor/core, one maximum application core, and 16 shuffle partitions. They were not executed. Each gate requires separate approval.

### A. Training-only refit

Reads only January–August 2015 input partitions; creates a local model directory. It does not access validation or test data.

```bash
/opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client --conf spark.driver.memory=768m --conf spark.executor.memory=768m --conf spark.executor.cores=1 --conf spark.cores.max=1 --conf spark.sql.shuffle.partitions=16 jobs/ml/refit_selected_tree.py --training-report /artifacts/training_report.json --reconstructed-report /artifacts/reconstructed_evaluation.json --local-model-path /artifacts/reconstructed_v1_20261125_pipeline --train-approved
```

Expected output: local `PipelineModel` directory. Check report hashes and date filters first; preserve stdout/stderr and the `REFIT_RESULT`. Ensure local disk capacity. Recovery: retain the failed local output for inspection and use a new path only after separately approved cleanup/retry.

### B. Model persistence and reload validation

Reads the local refit model, the two reports, and a small validation-period sample; writes a unique HDFS staging directory and promotes only after manifest and probability comparison succeed.

```bash
export HADOOP_USER_NAME=hadoop
/opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client --conf spark.driver.memory=768m --conf spark.executor.memory=768m --conf spark.executor.cores=1 --conf spark.cores.max=1 --conf spark.sql.shuffle.partitions=16 jobs/ml/persist_model.py --training-report /artifacts/training_report.json --reconstructed-report /artifacts/reconstructed_evaluation.json --local-model-path /artifacts/reconstructed_v1_20261125_pipeline --destination hdfs://namenode:9000/flight-delay/models/arrival_delay_pipeline/reconstructed_v1_20261125 --source-code-commit "$(git rev-parse HEAD)" --write-hdfs
```

Expected final paths: `.../reconstructed_v1_20261125/model/` and `.../_MODEL_MANIFEST.json`. Confirm destination absence, source hashes, executor resources and free HDFS space. Capture stdout/stderr, manifest and comparison row count. A failed unique staging path is retained; do not rerun over it or delete it without separate approval.

### C. Date-bounded prediction staging

Requires the separately rebuilt and validated versioned curated dataset containing non-null unique `source_record_id`. The existing historical curated dataset does not yet meet that contract; do not run until its controlled rebuild and Hive migration are separately approved and verified.

```bash
export HADOOP_USER_NAME=hadoop
/opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client --conf spark.driver.memory=768m --conf spark.executor.memory=768m --conf spark.executor.cores=1 --conf spark.cores.max=1 --conf spark.sql.shuffle.partitions=16 jobs/ml/predict_flights.py --model-path hdfs://namenode:9000/flight-delay/models/arrival_delay_pipeline/reconstructed_v1_20261125 --model-version reconstructed_v1_20261125 --batch-id flight-schedule-201506 --start-date 2015-06-01 --end-date 2015-06-30 --input-path hdfs://namenode:9000/flight-delay/processed/flights_partitioned_source_id_v1/ --output-root hdfs://namenode:9000/flight-delay/predictions/arrival_delay --write-hdfs
```

Expected output: a unique staging path under predictions `_staging/` and its validated batch manifest. Confirm approved non-test dates, model manifest, ID uniqueness, batch ID absence, resources and output capacity. Preserve counts, schema, manifest and logs. Failure leaves staging for inspection.

### D. Validate and promote the staged batch

Use the exact staging URI printed by gate C. This operation does not reread source flights; it validates staged Parquet and renames only if the target is absent.

```bash
export HADOOP_USER_NAME=hadoop
/opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client --conf spark.driver.memory=768m --conf spark.executor.memory=768m --conf spark.executor.cores=1 --conf spark.cores.max=1 --conf spark.sql.shuffle.partitions=16 jobs/ml/promote_prediction_batch.py --staging-path <staging-path-from-C> --output-root hdfs://namenode:9000/flight-delay/predictions/arrival_delay --batch-id flight-schedule-201506 --model-version reconstructed_v1_20261125 --promote-hdfs
```

Expected output: final `batch_id=flight-schedule-201506/` path. Validate `_SUCCESS`, manifest, Parquet schema, partition structure, counts and destination absence. The same-filesystem rename is the promotion; if it fails, retain stage and logs.

### E. Hive table and approved partition registration

HiveServer2 is not part of the current Compose stack; the project uses Spark with the remote Hive Metastore at `thrift://hive-metastore:9083`. First perform a read-only table/schema/location and partition-location inspection. If the table is absent and the definition is approved, apply the reviewed DDL using the Spark SQL CLI configured for the metastore:

```bash
/opt/spark/bin/spark-sql --master spark://spark-master:7077 --conf spark.sql.catalogImplementation=hive --conf spark.sql.hive.metastore.version=4.1.0 --conf spark.sql.hive.metastore.uris=thrift://hive-metastore:9083 -f sql/ml/register_predictions.sql
```

For registration, copy the promoted `_BATCH_MANIFEST.json` and a read-only export of existing partition locations to the client, then generate only required additions:

```bash
python3 jobs/ml/plan_hive_registration.py --batch-manifest /artifacts/flight-schedule-201506-manifest.json --existing-partitions /artifacts/arrival_delay_predictions-existing-partitions.json
```

Review the printed SQL and current locations, then execute only approved statements with the same configured `spark-sql` connection. Exact matching existing partitions are skipped; a conflicting location is an error. Capture DDL, table schema/location, explicit partition list, validation-query results and logs. Do not run automatic repair. If registration fails, leave HDFS files unchanged and reconcile the metastore before retrying.

## Source identity validation phase closure

### Verified evidence

- The tested runtime was Spark/PySpark 4.2.1, Python 3.10.12 and Java 17.0.20.1, using the pinned project image and isolated synthetic fixtures.
- The full unit discovery run passed 49 tests. Identity determinism across repeat runs and Spark sessions, duplicate-row retention with distinct occurrence IDs, null/duplicate checks, ETL eligibility behavior, and local Parquet ID round-trip passed.
- Synthetic benchmarks completed at 10,000, 100,000 and 500,000 rows. The largest successful benchmark was 500,000 rows; row counts and eligibility matched the legacy ETL at each size. The 10,000-row business output also matched as a multiset.
- The benchmark container was limited to 4 CPUs and 5 GiB, and reached 1.83 GiB peak memory at 500,000 rows. This is a measurement of that synthetic local run, not a production capacity result.
- The configured full source count is 5,819,079 rows. No benchmark at that scale was run.

### Unverified assumptions and blockers

1. Full-scale performance for 5,819,079 records is unvalidated.
2. Behavior under the actual Spark executor memory, cores, shuffle and spill constraints has not been tested. The synthetic benchmark used more resources than the documented 768-MiB executor configuration.
3. Stability of historical raw source URIs, as observed through `input_file_name()`, is unverified. File relocation changes IDs; identical copies have stable occurrence-ID sets but no guaranteed copy-to-ordinal mapping.
4. Existing curated data has not been rebuilt with `source_record_id`; treat it as lacking the column until a controlled rebuild is completed and validated.
5. Hive schema/location migration has not been approved or performed.
6. Model refit/persistence, prediction deployment/batch publication, and Hive registration remain unexecuted. No gate A–E command above was run.

These facts do not establish production readiness. The next phase must validate scale and resources before approval of any historical rebuild. After that, historical source provenance must be confirmed, the new curated path must be built and validated, and Hive migration and subsequent model/prediction operations each require their own approval.

## Next Phase — Full-Scale Resource-Qualified Validation

Do not run the full-scale benchmark as part of this phase. The next phase should use synthetic data only and pursue these objectives before any historical rebuild:

- Generate a repeatable synthetic dataset representative of 5,819,079 records, including realistic nulls, skew and exact duplicate occurrences without using curated or reserved-period data.
- Run in a disposable environment with Spark settings matched as closely as safely possible to the project’s actual executor memory, core limits, shuffle partitions and storage behavior. Record differences from production configuration.
- Measure end-to-end runtime, peak driver/executor/container memory, shuffle read/write and spill, task skew, failures, and local Parquet output size and readback.
- Validate source ID determinism across repeated runs and sessions, duplicate preservation, uniqueness, null handling and Parquet round-trip at the full synthetic scale.
- Compare row counts, eligibility metrics and business columns against the legacy ETL on identical generated input.
- Use measured throughput and resource behavior to establish a realistic full-rebuild execution-time estimate with assumptions stated.
- Investigate and benchmark a focused optimization if memory, shuffle, skew or runtime exceeds the approved limits.

The next phase must finish with a resource-based go/no-go recommendation. It must not write to production HDFS, alter Hive, train or persist a model, or run prediction deployment unless those actions are separately authorized.
