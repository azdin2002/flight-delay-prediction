# Phase 7 — Spark MLlib flight delay classification

**Status:** Validation-based model selection is unchanged. An initial split-count audit aggregated row and label counts for all chronological splits, including test. The original selected Decision Tree was then evaluated on test once, but those metrics were lost after a serialization failure. An explicitly authorized exact-configuration refit produced the second model evaluation. Its metrics belong to the reconstructed model, not the original fitted model. No model or prediction dataset has been written to HDFS.

## Objective and target

The model predicts, before scheduled departure, whether arrival delay will be greater than 15 minutes. The ETL target is `is_delayed`: 1 when arrival delay is strictly greater than 15 minutes and 0 otherwise. Missing arrival delay is unlabeled and excluded from supervised training.

Training uses the existing `is_ml_eligible` flag, which excludes cancelled, diverted, unlabeled, or invalid-predictor records. Inference uses the ETL's `is_valid_ml_predictors` flag instead. At the prediction moment the eventual cancellation, diversion, and arrival delay are not known, so inference must not require them.

## Features and leakage controls

The only predictors are the ETL allowlist:

| Field | Preparation |
|---|---|
| `airline` | String indexer, then one hot encoding |
| `origin_airport` | String indexer, then one hot encoding |
| `destination_airport` | String indexer, then one hot encoding |
| `month`, `day`, `day_of_week` | Standard scaled numeric vector |
| `scheduled_hour`, `scheduled_minute` | Standard scaled numeric vector |
| `distance` | Standard scaled numeric vector |

Categorical indexers and numeric scaling are fitted on training data only. Indexers retain an unknown-category bucket. Numeric vector assembly fails on invalid values; the ETL eligibility flag already excludes null and out-of-domain predictors. `flight_date` is used for splitting only.

The feature vector excludes `departure_delay`, `arrival_delay`, actual departure and arrival times, taxi times, wheels off/on, cancellation and diversion fields, and delay causes. The label is retained separately as `is_delayed`.

## Chronological split and live counts

The live Parquet dataset was re-read with a narrow Spark scan on 2026-11-24. The audit confirmed 5,714,008 eligible records, with dates from 2015-01-01 through 2015-12-31.

| Split | Period | Rows | Delayed | Not delayed |
|---|---|---:|---:|---:|
| Train | 2015-01-01–2015-08-31 | 3,836,893 | 747,836 | 3,089,057 |
| Validation | 2015-09-01–2015-10-31 | 945,031 | 114,773 | 830,258 |
| Final test | 2015-11-01–2015-12-31 | 932,084 | 160,889 | 771,195 |

The splits are chronological; rows are not randomly mixed. Before candidate fitting, `audit_split_counts` aggregates row and label counts across all three date ranges to verify these reference counts. That audit includes test rows and labels, but does not compute model predictions or inform candidate selection. Thus “second” below refers to the second model evaluation, not the second literal read or scan of test data.

## Baseline and candidate validation results

The validation majority-class baseline predicts no delay. It has 87.86% accuracy, 0 precision, 0 recall, 0 F1, ROC-AUC 0.500, and PR-AUC 0.121. Its confusion matrix is TN=830,258, FP=0, FN=114,773, TP=0. This shows why accuracy alone is not useful for this imbalanced target.

The models below were fitted on all 3,836,893 training rows and selected by validation F1 over thresholds 0.15–0.75. Runtime is classifier fit time on the single Spark executor; preprocessing was fitted once on training rows and reused. Metrics are from the validation set only.

| Candidate | Parameters | Fit sec | Threshold | Accuracy | Precision | Recall | F1 | ROC-AUC | PR-AUC | TN / FP / FN / TP |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| Logistic Regression, unweighted | 20 iterations, L2, regParam 0.01 | 79.529 | 0.20 | 0.6062 | 0.1623 | 0.5391 | 0.2495 | 0.6054 | 0.1628 | 510,967 / 319,291 / 52,900 / 61,873 |
| Logistic Regression, balanced | 20 iterations, L2, regParam 0.01 | 76.605 | 0.50 | 0.6006 | 0.1621 | 0.5491 | 0.2503 | 0.6054 | 0.1624 | 504,583 / 325,675 / 51,752 / 63,021 |
| Logistic Regression, balanced | 20 iterations, L2, regParam 0.10 | 83.510 | 0.50 | 0.5998 | 0.1620 | 0.5499 | 0.2502 | 0.6051 | 0.1624 | 503,765 / 326,493 / 51,664 / 63,109 |
| Decision Tree, balanced | maxDepth 6, maxBins 32, minInstancesPerNode 100 | 182.609 | 0.45 | 0.5605 | 0.1598 | 0.6149 | **0.2537** | 0.5895 | 0.1564 | 459,153 / 371,105 / 44,195 / 70,578 |

The Decision Tree is the validation selection under the implemented rule: highest F1, then PR-AUC, recall, and precision. Its threshold of 0.45 raises delayed-flight recall to 61.5%, with precision 16.0% and a high false-positive count. Its ranking metrics are weaker than the Logistic Regression candidates. This is a tradeoff for review, not evidence that the tree is universally better.

Balanced weights are computed as `training_rows / (2 * class_rows)` for each class. No rows are oversampled or undersampled. Weighting changed Logistic Regression recall slightly but did not improve PR-AUC. A small regularization comparison (0.01 and 0.10) produced near-tied results.

Random Forest was not run. The first controlled comparison used three Logistic Regression configurations and one bounded Decision Tree. Its split-count audit scanned test labels before fitting; after validation selection, the selected model was evaluated on test once. The original validation-based candidate selection remains unchanged.

## Final test evaluation and feature importance

The selected Decision Tree and threshold were frozen based on validation before its original November–December scoring evaluation. Those aggregate metrics were lost when Spark later failed while attempting to save a local model from an executor: the driver-only temporary filesystem was not visible to the executor. The original fitted tree and driver container were unavailable for recovery. The earlier split-count audit had also scanned test rows and labels; it was an integrity count, not a model evaluation. No HDFS write was attempted.

### Authorized reconstructed-model evaluation

An exact-configuration refit used only the January–August 2015 training rows, the same ETL eligibility rule, feature projection, and preprocessing pipeline, and the original inverse-frequency class weights. It fit only the already selected balanced Decision Tree; it did not fit alternative candidates or tune the threshold. A single cached score frame was generated for the November–December test set, and all reported metrics were computed from that frame. This was the second model evaluation of test data; test rows and labels had already been scanned by the initial split-count audit. The reported metrics belong to the reconstructed model and must not be attributed to the original fitted model or described as the original model's results.

The preserved `reconstructed_evaluation.json` still contains the earlier `recovery_test_access` field wording; that evidence file is intentionally unchanged. Read it as the second **model evaluation**, consistent with the distinction above. The recovery job now emits `recovery_test_evaluation` with the corrected terminology.

| Model | Threshold | Rows | Accuracy | Precision | Recall | F1 | ROC-AUC | PR-AUC | TN / FP / FN / TP |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| Reconstructed balanced Decision Tree | 0.45 | 932,084 | 0.5598 | 0.2186 | 0.6025 | 0.3209 | 0.5768 | 0.2133 | 424,808 / 346,387 / 63,959 / 96,930 |

The recovered configuration is `maxDepth=6`, `maxBins=32`, `minInstancesPerNode=100`, `seed=20261124`, `featuresCol=features`, `labelCol=is_delayed`, and `weightCol=class_weight`. The threshold remains 0.45, selected from validation. There are 3,836,893 training rows and 670 assembled features. The class weights were 0.621046 for not-delayed flights and 2.565331 for delayed flights, calculated as `N_train / (2 * class_count)` without resampling.

Preprocessing fit took 22.723 seconds, the classifier fit took 174.193 seconds, total training took 198.199 seconds, and the one test scoring and metric pass took 16.728 seconds. The separate recovery report and full Spark log are preserved at `/home/hp/flight-delay-stagec-20261124/reconstructed_evaluation.json` and `/home/hp/flight-delay-stagec-20261124/reconstructed_evaluation.log`. The original `training_report.json` was preserved without modification.

The implementation maps logistic coefficients or tree feature importance values to one-hot category labels and standardized numeric feature names. The selected tree's values still need to be captured and interpreted without causal claims.

## Inference and flight identity

`predict_flights.py` loads a `PipelineModel`, filters by predictor validity, applies the frozen threshold, and returns flight date, airline, origin, destination, scheduled departure, predicted label, delay probability, and model version. It does not include actual delay or post-departure fields.

The curated schema has no dedicated stable flight identifier. A composite of date, airline, flight number, tail number, route, and scheduled time may collide when source rows duplicate or schedule/tail data is missing or corrected. No composite key has been certified unique, so the current prediction schema does not invent an identifier.

## Persistence and HDFS approval gate

The proposed model destination from the phase instructions is:

```text
hdfs://namenode:9000/flight-delay/models/arrival_delay_pipeline/v1_20261124
```

The proposed prediction destination is:

```text
hdfs://namenode:9000/flight-delay/predictions/arrival_delay/v1_20261124
```

Both destinations must be checked again before use. The model writer and prediction writer fail closed: they require an explicit authorization flag, require `HADOOP_USER_NAME=hadoop`, and refuse an existing path. The selected model's version, threshold, periods, feature schema, parameters, and evaluation report are prepared as a sidecar under the model directory. The pipeline is reloaded after saving and compared on a small validation sample; this does not use the final test set.

The persistence entrypoint currently expects top-level `selected_candidate`, `selected_threshold`, `final_test_metrics`, and `split_counts` in its input report. The preserved original training report is failed and has no populated selection or final metrics. The reconstructed report uses nested `selection` and `test_metrics` fields and lacks the required split-count structure. Neither preserved report satisfies the current persistence input contract. A separately approved integration change is required before persistence can consume this evidence. No HDFS write or model persistence is authorized by this phase review.

No HDFS model or prediction write has occurred. Exact size estimates and a write plan must be presented before the approval gate. The output-size estimate and stable-id decision remain open.

## Resource observations

The Spark master container has a 512 MiB cgroup limit. Running a Spark client inside it reached 99.9% memory and was stopped. The subsequent candidate run used a disposable external client container capped at 1.5 GiB, with one 768 MiB executor. Worker use peaked around 1.4 GiB of 2.5 GiB (about 56%) and returned to baseline after the failed local serialization. No Compose services were recreated for these experiments.

Spark 4.2.1 uses Python 3.10.12 in the updated image. NumPy 1.26.4 is pinned. Driver and worker imports, including MLlib vector operations, were verified earlier. Spark's native BLAS library was unavailable in the image; Spark used its fallback implementation.

## Tests

The Stage B baseline was 49 passing unittests. The Stage C implementation previously passed 64 tests. After adding the reconstruction guard tests, the full suite passed: **66 tests** on the Spark 4.2.1 image. The passing run used `PYTHONPATH=/workspace:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.9-src.zip`; an initial test invocation without Spark's Python path failed at import time and is preserved separately in `reconstructed_unittest.log`. The corrected run is preserved in `reconstructed_unittest_sparkpath.log`. No generated model binary is stored in the repository.

## Reproducibility commands

The training and reconstruction commands below are historical only. **Do not run them as ordinary verification:** they refit models, access the November–December test partition, and write local reports. The preserved run log does not contain the original candidate job's outer Docker command; its block documents the repository CLI and recorded Spark configuration rather than claiming to be a verbatim shell transcript.

### Local unit tests

The saved full-suite run used the Spark 4.2.1 image in a temporary client container with the repository mounted at `/workspace`. These tests launch local Spark sessions, fit only small fixture models, and use temporary local directories for persistence round trips; they do not read the curated HDFS dataset or the November–December test partition.

```bash
SPARK_HOME=/opt/spark PYTHONPATH=/workspace:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.9-src.zip python3 -m unittest discover -s tests -v
```

### Historical candidate training — do not rerun

This repository entrypoint fits the Logistic Regression candidates and the balanced Decision Tree, selects on validation, and evaluates the selected candidate on test. Its initial split-count audit also scans row and label counts for test. It writes the experiment report to the local path shown. The recorded Spark settings used a client-mode driver, one executor core with 768 MiB, one maximum core, and 16 shuffle partitions; the disposable client had a 1.5 GiB memory cap. The exact outer Docker invocation was not preserved.

```bash
/opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client --conf spark.driver.memory=768m --conf spark.executor.memory=768m --conf spark.executor.cores=1 --conf spark.cores.max=1 --conf spark.sql.shuffle.partitions=16 jobs/ml/train_model.py --input-path hdfs://namenode:9000/flight-delay/processed/flights_partitioned/ --report-path /stagec-artifacts/training_report.json
```

The report path above is the existing historical report location; `train_model.py` refuses to overwrite it. Do not select a new report path to bypass that guard and rerun the workflow.

### Historical reconstructed evaluation — do not rerun

This was the `spark-submit` command inside the temporary client container. The project was mounted at `/workspace`, the evidence directory at `/artifacts`, the client joined `flight_prediction_network`, and the image was `flight-prediction-spark:4.2.1` with a 1.5 GiB memory limit. It refits only the selected tree on training data, then evaluates test once. The output report already exists and the script refuses to overwrite it.

```bash
/opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client --conf spark.driver.memory=768m --conf spark.executor.memory=768m --conf spark.executor.cores=1 --conf spark.cores.max=1 --conf spark.sql.shuffle.partitions=16 jobs/ml/reconstruct_selected_tree.py --original-report /artifacts/training_report.json --output-report /artifacts/reconstructed_evaluation.json
```

### Prediction/inference — requires separate model approval

The CLI has no output path in this example, so it prints a prediction count and sample instead of writing a prediction dataset. The model URI is the proposed path documented above; no model is currently saved there. This command reads the full curated HDFS dataset, including November–December rows, and runs inference. Do not use it as ordinary verification or run it without a separately approved saved model. Adding `--output-path` together with `--write-hdfs` writes predictions and requires separate authorization.

```bash
/opt/spark/bin/spark-submit --master spark://spark-master:7077 jobs/ml/predict_flights.py --model-path hdfs://namenode:9000/flight-delay/models/arrival_delay_pipeline/v1_20261124 --model-version v1_20261124 --threshold 0.45
```

## Current limitations

- The reconstructed model's metrics are not the original fitted model's metrics.
- Random Forest was not evaluated.
- The reconstructed tree's feature importance has not been captured.
- No HDFS model or prediction write has been approved or attempted.
- Prediction output size and composite-key uniqueness are not yet measured.
- README status must remain unchanged until Phase 7 is genuinely complete.
