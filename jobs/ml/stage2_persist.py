#!/usr/bin/env python3
"""Gated Stage 2 ML persistence jobs for the native Spark cluster.

Every write subcommand requires --write and an explicit run id. Each mode is
one Spark application so the operator can check host memory between stages.
"""
from __future__ import annotations

import argparse
import json
import os
from datetime import datetime, timezone
from pathlib import Path

from pyspark import StorageLevel
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import DecisionTreeClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, functions as F

from jobs.etl.transform_flights import ML_LABEL_COLUMN
from jobs.ml.evaluate_model import threshold_metrics
from jobs.ml.feature_pipeline import (
    CATEGORICAL_FEATURE_COLUMNS,
    NUMERIC_FEATURE_COLUMNS,
    build_feature_pipeline,
    feature_names_from_preprocessor,
    prepare_ml_training_data,
)
from jobs.ml.model_utils import (
    DATE_SPLITS,
    balanced_class_weights,
    hdfs_path_exists,
    hdfs_path_size,
    load_pipeline_model,
    save_pipeline_hdfs,
    with_class_weights,
    write_hdfs_json,
)
from jobs.ml.reconstruct_selected_tree import reconstruction_spec

INPUT = "hdfs://namenode:9000/flight-delay/processed/flights_partitioned/"
MODEL_ROOT = "hdfs://namenode:9000/flight-delay/models/arrival_delay_pipeline/staging"
ANALYTICS_ROOT = "hdfs://namenode:9000/flight-delay/analytics/staging"
KEYS = [
    "year", "month", "day", "airline", "flight_number", "origin_airport",
    "destination_airport", "scheduled_departure",
]
EXPECTED = {
    "train": 3_836_893,
    "validation": 945_031,
    "test": 932_084,
}
EXPECTED_METRICS = {
    "roc_auc": 0.5768, "pr_auc": 0.2133, "precision": 0.2186,
    "recall": 0.6025, "f1": 0.3209,
}
EXPECTED_CONFUSION = {"tn": 424_808, "fp": 346_387, "fn": 63_959, "tp": 96_930}


def _safe_run_id(value: str) -> str:
    if not value or any(ch not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_" for ch in value):
        raise ValueError("run-id may contain only letters, digits, hyphen, and underscore")
    return value


def _spark(app: str) -> SparkSession:
    warehouse = f"/tmp/flight-delay-stage2-warehouse-{os.getpid()}"
    return (SparkSession.builder.appName(app)
            .config("spark.master", "spark://spark-master:7077")
            .config("spark.cores.max", "1")
            .config("spark.executorEnv.HADOOP_USER_NAME", "hadoop")
            .config("spark.sql.catalogImplementation", "in-memory")
            # The default filesystem is HDFS. Make this driver-only temporary
            # warehouse explicitly local so Spark cannot create an HDFS path.
            .config("spark.sql.warehouse.dir", f"file:{warehouse}")
            .config("spark.sql.shuffle.partitions", "16")
            .config("spark.local.dir", f"/tmp/flight-delay-stage2-local-{os.getpid()}")
            .getOrCreate())


def _split(curated, name: str):
    start, end = DATE_SPLITS[name]
    return prepare_ml_training_data(curated.filter(
        F.col("is_ml_eligible") & F.col("flight_date").between(
            F.lit(start).cast("date"), F.lit(end).cast("date")
        )
    ))


def _keyed_split(curated, name: str):
    start, end = DATE_SPLITS[name]
    return curated.filter(
        F.col("is_ml_eligible") & F.col("flight_date").between(
            F.lit(start).cast("date"), F.lit(end).cast("date")
        )
    ).select(*dict.fromkeys([
        *KEYS, ML_LABEL_COLUMN, *CATEGORICAL_FEATURE_COLUMNS, *NUMERIC_FEATURE_COLUMNS,
    ]))


def _ordered_feature_sample(curated, split_name: str, limit: int):
    """Return a deterministic, unambiguous natural-key feature sample."""
    columns = tuple(dict.fromkeys([
        *KEYS, ML_LABEL_COLUMN, *CATEGORICAL_FEATURE_COLUMNS, *NUMERIC_FEATURE_COLUMNS,
    ]))
    return _keyed_split(curated, split_name).select(
        *(F.col(column).alias(column) for column in columns)
    ).orderBy(*(F.col(column) for column in KEYS)).limit(limit)


def _summary_memory(spark):
    runtime = spark._jvm.java.lang.Runtime.getRuntime()
    return {
        "driver_heap_used_bytes": int(runtime.totalMemory() - runtime.freeMemory()),
        "driver_heap_max_bytes": int(runtime.maxMemory()),
        "executor_memory_status": str(spark.sparkContext._jsc.sc().getExecutorMemoryStatus()),
    }


def smoke(run_id: str, write: bool) -> dict:
    if not write:
        raise PermissionError("smoke requires the explicit --write flag")
    run_id = _safe_run_id(run_id)
    destination = f"hdfs://namenode:9000/flight-delay/staging/ml_smoke_{run_id}"
    spark = _spark("FlightDelayStage2Smoke")
    try:
        rows = [(float(i % 7), float(i % 3), float(i % 2)) for i in range(1000)]
        source = spark.createDataFrame(rows, "x double, y double, label double")
        assembler = VectorAssembler(inputCols=["x", "y"], outputCol="features")
        pipeline = Pipeline(stages=[assembler, DecisionTreeClassifier(
            featuresCol="features", labelCol="label", maxDepth=2,
            maxBins=16, minInstancesPerNode=1, impurity="gini", seed=20261124,
        )])
        model = pipeline.fit(source)
        if hdfs_path_exists(spark, destination):
            raise FileExistsError(f"refusing to overwrite {destination}")
        model.write().save(destination)
        loaded = PipelineModel.load(destination)
        before = model.transform(source).select("prediction", "probability").collect()
        after = loaded.transform(source).select("prediction", "probability").collect()
        if before != after or len(after) != 1000:
            raise RuntimeError("smoke round-trip predictions differ")
        size = hdfs_path_size(spark, destination)
        path = spark._jvm.org.apache.hadoop.fs.Path(destination)
        filesystem = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
        if not filesystem.delete(path, True):
            raise RuntimeError(f"could not delete validated smoke path: {destination}")
        if hdfs_path_exists(spark, destination):
            raise RuntimeError("validated smoke path still exists after exact-path removal")
        return {"run_id": run_id, "rows": 1000, "predictions_match": True,
                "size_bytes_before_delete": size, "deleted_exact_path": destination}
    finally:
        spark.stop()


def dry_run(run_id: str) -> dict:
    run_id = _safe_run_id(run_id)
    spark = _spark("FlightDelayStage2DryRun")
    try:
        curated = spark.read.parquet(INPUT)
        counts = {name: _split(curated, name).count() for name in DATE_SPLITS}
        if counts != EXPECTED:
            raise ValueError(f"split counts mismatch: {counts}")
        test = _keyed_split(curated, "test")
        groups = test.groupBy("year", "month", "airline").count().count()
        print("TRAIN_PLAN_BEGIN", flush=True)
        _split(curated, "train").explain(True)
        result = {"run_id": run_id, "input": INPUT, "split_rows": counts,
                  "distinct_test_year_month_airline_groups": groups,
                  "training_plan": "printed above; input reads and counts only, no model fit or test scoring",
                  "memory": _summary_memory(spark), "writes": False}
        print("DRY_RUN=" + json.dumps(result, sort_keys=True), flush=True)
        return result
    finally:
        spark.stop()


def _fit_selected(spark, curated, spec):
    train = _split(curated, "train")
    expected = int(spec["train_counts"]["rows"])
    actual = train.count()
    if actual != expected:
        raise ValueError(f"train count differs: expected {expected}, got {actual}")
    preprocessor = build_feature_pipeline().fit(train)
    prepared = preprocessor.transform(train)
    features = int(prepared.select("features").first()["features"].size)
    if features != int(spec["feature_count"]):
        raise ValueError(f"feature count differs: expected {spec['feature_count']}, got {features}")
    weights = balanced_class_weights({
        0: int(spec["train_counts"]["not_delayed"]),
        1: int(spec["train_counts"]["delayed"]),
    })
    weighted = with_class_weights(prepared, weights)
    estimator = DecisionTreeClassifier(**spec["candidate"]["parameters"])
    tree = estimator.fit(weighted)
    return PipelineModel(stages=[*preprocessor.stages, tree]), weights


def train_write(report_path: str, run_id: str, write: bool) -> dict:
    if not write:
        raise PermissionError("model write requires the explicit --write flag")
    run_id = _safe_run_id(run_id)
    git_commit = os.environ.get("STAGE2_GIT_COMMIT", "").strip()
    if len(git_commit) != 40 or any(character not in "0123456789abcdef" for character in git_commit):
        raise ValueError("STAGE2_GIT_COMMIT must be the 40-character committed source revision")
    spec = reconstruction_spec(report_path)
    destination = f"{MODEL_ROOT}/{run_id}"
    spark = _spark("FlightDelayStage2TrainPersist")
    try:
        curated = spark.read.parquet(INPUT)
        model, weights = _fit_selected(spark, curated, spec)
        validation_row_count = _split(curated, "validation").count()
        test_rows = _keyed_split(curated, "test")
        test_row_count = test_rows.count()
        test_group_count = test_rows.groupBy("year", "month", "airline").count().count()
        save_pipeline_hdfs(model, spark, destination, write_authorized=True)
        manifest = {
            "run_id": run_id,
            "git_commit": git_commit,
            "spark_version": spark.version,
            "feature_columns": [*CATEGORICAL_FEATURE_COLUMNS, *NUMERIC_FEATURE_COLUMNS],
            "label_definition": "is_delayed = 1 when arrival_delay > 15 minutes; eligible rows only",
            "split_dates": DATE_SPLITS,
            "threshold": spec["threshold"],
            "class_weights": {str(key): value for key, value in weights.items()},
            "train_row_count": EXPECTED["train"],
            "validation_row_count": validation_row_count,
            "test_row_count": test_row_count,
            "test_group_count": test_group_count,
            "decision_tree": spec["candidate"]["parameters"],
            "created_utc": datetime.now(timezone.utc).isoformat(),
        }
        manifest_size = write_hdfs_json(spark, destination + "/manifest.json", manifest,
                                        write_authorized=True)
        loaded = load_pipeline_model(destination)
        sample = _ordered_feature_sample(curated, "validation", 10_000)
        first = model.transform(sample).select(
            *(F.col(column).alias(column) for column in KEYS), "prediction", "probability"
        ).collect()
        second = loaded.transform(sample).select(
            *(F.col(column).alias(column) for column in KEYS), "prediction", "probability"
        ).collect()
        if first != second or len(second) != 10_000:
            raise RuntimeError(f"loaded model disagrees on ordered sample: {len(second)} rows")
        size = hdfs_path_size(spark, destination)
        if size >= 50 * 1024 * 1024:
            raise ValueError(f"model artifact is over 50 MiB: {size}")
        return {"run_id": run_id, "path": destination, "size_bytes": size,
                "manifest_bytes": manifest_size, "loaded_model_match_rows": len(second),
                "ordered_keys": KEYS, "memory": _summary_memory(spark)}
    finally:
        spark.stop()


def _metrics(scored, threshold: float):
    cm = threshold_metrics(scored, (threshold,))[0]
    roc = BinaryClassificationEvaluator(labelCol=ML_LABEL_COLUMN,
        rawPredictionCol="rawPrediction", metricName="areaUnderROC").evaluate(scored)
    pr = BinaryClassificationEvaluator(labelCol=ML_LABEL_COLUMN,
        rawPredictionCol="rawPrediction", metricName="areaUnderPR").evaluate(scored)
    return {**cm, "roc_auc": float(roc), "pr_auc": float(pr)}


def evaluate(run_id: str) -> dict:
    run_id = _safe_run_id(run_id)
    spec_path = f"{MODEL_ROOT}/{run_id}"
    spark = _spark("FlightDelayStage2EvaluateLoaded")
    scored = None
    try:
        loaded = load_pipeline_model(spec_path)
        test = _split(spark.read.parquet(INPUT), "test")
        scored = loaded.transform(test).select(ML_LABEL_COLUMN, "rawPrediction", "probability").persist(StorageLevel.MEMORY_AND_DISK)
        rows = scored.count()
        result = _metrics(scored, float(0.45))
        cm = result["confusion_matrix"]
        differences = {name: result[name] - expected for name, expected in EXPECTED_METRICS.items()}
        result.update({"rows": rows, "confusion_match": cm == EXPECTED_CONFUSION,
                       "metric_differences": differences,
                       "model_path": spec_path, "memory": _summary_memory(spark)})
        fail = rows != EXPECTED["test"] or cm != EXPECTED_CONFUSION or any(abs(v) > 0.0005 for v in differences.values())
        result["gate_passed"] = not fail
        output = f"/tmp/flight-delay-stage2-evaluation-{run_id}.json"
        with open(output, "x", encoding="utf-8") as stream:
            json.dump(result, stream, sort_keys=True, indent=2)
            stream.write("\n")
        result["evaluation_result_file"] = output
        print("LOADED_MODEL_TEST_EVALUATION=" + json.dumps(result, sort_keys=True), flush=True)
        if fail:
            raise RuntimeError("loaded model evaluation differs beyond the approved tolerance; stop before table writes")
        return result
    finally:
        if scored is not None:
            scored.unpersist(blocking=True)
        spark.stop()


def _table_rows(report_path: str, eval_result: dict, test_label_counts: dict[int, int]):
    report = json.loads(Path(report_path).read_text(encoding="utf-8"))
    comparisons, confusions = [], []
    for c in report["candidates"]:
        metrics = c["validation_best_threshold"]
        selected = c["name"] == "decision_tree_balanced_d6"
        configuration = dict(c["parameters"])
        if selected:
            configuration["impurity"] = "gini"
        comparisons.append({"model": c["name"], "configuration": json.dumps(configuration, sort_keys=True),
            "split": "validation", "rows": int(report["split_counts"]["validation"]["rows"]),
            "roc_auc": float(c["validation_roc_auc"]), "pr_auc": float(c["validation_pr_auc"]),
            "precision": float(metrics["precision"]), "recall": float(metrics["recall"]),
            "f1": float(metrics["f1"]), "threshold": float(metrics["threshold"]), "is_selected": selected})
        cm = metrics["confusion_matrix"]
        confusions.append({"split": "validation", "model": c["name"],
            "tn": int(cm["tn"]), "fp": int(cm["fp"]), "fn": int(cm["fn"]), "tp": int(cm["tp"])})
    tree_candidate = next(c for c in report["candidates"] if c["name"] == "decision_tree_balanced_d6")
    comparisons.append({"model": "decision_tree_balanced_d6", "configuration": json.dumps(
        {**tree_candidate["parameters"], "impurity": "gini"}, sort_keys=True),
        "split": "test", "rows": int(eval_result["rows"]), "roc_auc": float(eval_result["roc_auc"]),
        "pr_auc": float(eval_result["pr_auc"]), "precision": float(eval_result["precision"]),
        "recall": float(eval_result["recall"]), "f1": float(eval_result["f1"]),
        "threshold": 0.45, "is_selected": True})
    cm = eval_result["confusion_matrix"]
    confusions.append({"split": "test", "model": "decision_tree_balanced_d6",
        **{key: int(cm[key]) for key in ("tn", "fp", "fn", "tp")}})
    negatives, positives = int(test_label_counts[0]), int(test_label_counts[1])
    baseline = {"model": "baseline_always_not_delayed", "configuration": "constant prediction 0",
        "split": "test", "rows": negatives + positives, "roc_auc": 0.5,
        "pr_auc": positives / (negatives + positives), "precision": 0.0, "recall": 0.0,
        "f1": 0.0, "threshold": 0.5, "is_selected": False}
    comparisons.append(baseline)
    confusions.append({"split": "test", "model": baseline["model"], "tn": negatives,
        "fp": 0, "fn": positives, "tp": 0})
    return comparisons, confusions


def write_tables(report_path: str, eval_json: str, run_id: str, write: bool) -> dict:
    if not write:
        raise PermissionError("table writes require the explicit --write flag")
    run_id = _safe_run_id(run_id)
    model_path = f"{MODEL_ROOT}/{run_id}"
    root = f"{ANALYTICS_ROOT}/{run_id}"
    spark = _spark("FlightDelayStage2WriteTables")
    try:
        loaded = load_pipeline_model(model_path)
        curated = spark.read.parquet(INPUT)
        test = _keyed_split(curated, "test").persist(StorageLevel.MEMORY_AND_DISK)
        label_counts = {int(row[ML_LABEL_COLUMN]): int(row["count"])
                        for row in test.groupBy(ML_LABEL_COLUMN).count().collect()}
        if label_counts != {0: 771_195, 1: 160_889}:
            raise ValueError(f"test-label counts changed: {label_counts}")
        # One scoring pass yields predictions and all test-period KPIs.
        transformed = loaded.transform(test).withColumn(
            "probability_delay", vector_to_array("probability")[1]
        ).withColumn("prediction", (F.col("probability_delay") >= F.lit(0.45)).cast("int"))
        groups = test.groupBy("year", "month", "airline").count().count()
        predictions = transformed.select(
            *KEYS, F.col(ML_LABEL_COLUMN).cast("int").alias("label"),
            F.col("probability_delay").cast("double").alias("probability"),
            F.col("prediction").cast("int"), F.lit(0.45).cast("double").alias("threshold"),
            F.lit(run_id).alias("model_version"),
        )
        # Test metrics were gated in the preceding stage; do not recompute them.
        with open(eval_json, encoding="utf-8") as stream:
            eval_result = json.load(stream)
        comparison_rows, confusion_rows = _table_rows(report_path, eval_result,
                                                       {0: label_counts[0], 1: label_counts[1]})
        actual = transformed.groupBy("year", "month", "airline").agg(
            F.count(F.lit(1)).cast("long").alias("actual_flights"),
            F.sum(F.col(ML_LABEL_COLUMN)).cast("long").alias("actual_delayed_flights"),
            F.avg(F.col(ML_LABEL_COLUMN).cast("double")).alias("actual_delay_rate"),
            F.sum(F.col("prediction")).cast("long").alias("predicted_delayed_flights"),
            F.avg(F.col("prediction").cast("double")).alias("predicted_delay_rate"),
        ).withColumn("predicted_flights", F.col("actual_flights")) \
         .withColumn("threshold", F.lit(0.45).cast("double")) \
         .withColumn("model_version", F.lit(run_id))
        importance = []
        stages = loaded.stages
        classifier = stages[-1]
        names = feature_names_from_preprocessor(PipelineModel(stages=stages[:-1]))
        values = classifier.featureImportances.toArray().tolist()
        aggregate = {name: 0.0 for name in (*CATEGORICAL_FEATURE_COLUMNS, *NUMERIC_FEATURE_COLUMNS)}
        for name, value in zip(names, values):
            original = name.split("=", 1)[0] if "=" in name else name
            if original.endswith("__index"):
                original = original[:-len("__index")]
            if original in aggregate:
                aggregate[original] += float(value)
        importance = [{"feature": key, "importance": aggregate[key], "aggregation": "sum(one-hot importances)"}
                      for key in (*CATEGORICAL_FEATURE_COLUMNS, *NUMERIC_FEATURE_COLUMNS)]
        comparison_df = spark.createDataFrame(comparison_rows)
        confusion_df = spark.createDataFrame(confusion_rows)
        importance_df = spark.createDataFrame(importance)
        datasets = {
            "model_comparison": comparison_df,
            "model_confusion": confusion_df,
            "model_feature_importance": importance_df,
            "model_predictions_test": predictions,
            "kpi_model_airline_month": actual,
        }
        expected_rows = {"model_comparison": 6, "model_confusion": 6,
                         "model_feature_importance": 9, "model_predictions_test": EXPECTED["test"],
                         "kpi_model_airline_month": groups}
        for name, frame in datasets.items():
            path = f"{root}/{name}"
            frame.write.mode("errorifexists").parquet(path)
            observed = spark.read.parquet(path)
            count = observed.count()
            if count != expected_rows[name]:
                raise ValueError(f"{name} row count: expected {expected_rows[name]}, got {count}")
            null_exprs = [F.sum(F.col(col).isNull().cast("long")).alias(col) for col in observed.columns]
            nulls = observed.agg(*null_exprs).first().asDict()
            if any(int(value or 0) for value in nulls.values()):
                raise ValueError(f"{name} contains nulls: {nulls}")
            print(f"TABLE={name} rows={count} schema={observed.schema.json()}", flush=True)
        sizes = {name: hdfs_path_size(spark, f"{root}/{name}") for name in datasets}
        total_size = sum(sizes.values())
        if total_size >= 150 * 1024 * 1024:
            raise ValueError(f"analytics staging exceeds 150 MiB: {total_size}")
        test.unpersist(blocking=True)
        return {"root": root, "rows": expected_rows, "distinct_groups": groups,
                "sizes_bytes": sizes, "total_size_bytes": total_size}
    finally:
        spark.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["smoke", "dry-run", "train-write", "evaluate", "write-tables"])
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--report", default="docs/training_report.json")
    parser.add_argument("--eval-json")
    parser.add_argument("--write", action="store_true")
    args = parser.parse_args()
    if args.mode == "smoke":
        result = smoke(args.run_id, args.write)
    elif args.mode == "dry-run":
        result = dry_run(args.run_id)
    elif args.mode == "train-write":
        result = train_write(args.report, args.run_id, args.write)
    elif args.mode == "evaluate":
        result = evaluate(args.run_id)
    else:
        if not args.eval_json:
            parser.error("write-tables requires --eval-json from the passing evaluate step")
        result = write_tables(args.report, args.eval_json, args.run_id, args.write)
    print("STAGE2_RESULT=" + json.dumps(result, sort_keys=True), flush=True)


if __name__ == "__main__":
    main()
