#!/usr/bin/env python3
"""Refit the selected Decision Tree and evaluate the test partition once.

This recovery job deliberately fits only the already selected candidate. It
never writes a model or predictions and writes a new local JSON report only.
"""

from __future__ import annotations

import argparse
import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pyspark import StorageLevel
from pyspark.ml.classification import DecisionTreeClassifier
from pyspark.sql import SparkSession, functions as F

from jobs.etl.transform_flights import ML_LABEL_COLUMN
from jobs.ml.evaluate_model import auc_metrics, threshold_metrics
from jobs.ml.feature_pipeline import build_feature_pipeline, prepare_ml_training_data
from jobs.ml.model_utils import DATE_SPLITS, balanced_class_weights, with_class_weights


EXPECTED_PARAMETERS = {
    "featuresCol": "features",
    "labelCol": ML_LABEL_COLUMN,
    "maxBins": 32,
    "maxDepth": 6,
    "minInstancesPerNode": 100,
    "impurity": "gini",
    "seed": 20261124,
    "weightCol": "class_weight",
}
EXPECTED_TRAIN_ROWS = 3_836_893


def reconstruction_spec(original_report_path: str) -> dict[str, Any]:
    """Recover and validate the sole selected tree and frozen threshold."""
    report = json.loads(Path(original_report_path).read_text(encoding="utf-8"))
    matches = [
        candidate
        for candidate in report.get("candidates", [])
        if candidate.get("name") == "decision_tree_balanced_d6"
    ]
    if len(matches) != 1:
        raise ValueError("preserved report must contain exactly one selected-tree candidate")
    candidate = matches[0]
    recorded_parameters = dict(candidate.get("parameters", {}))
    # Spark's DecisionTreeClassifier default was gini; persist it explicitly.
    recorded_parameters.setdefault("impurity", "gini")
    if recorded_parameters != EXPECTED_PARAMETERS:
        raise ValueError(
            "preserved Decision Tree parameters differ from the authorized configuration: "
            + json.dumps(candidate.get("parameters"), sort_keys=True)
        )
    threshold = float(candidate["validation_best_threshold"]["threshold"])
    if threshold != 0.45:
        raise ValueError(f"preserved validation threshold is {threshold}, expected 0.45")
    train_count = report["split_counts"]["train"]
    if int(train_count["rows"]) != EXPECTED_TRAIN_ROWS:
        raise ValueError("preserved training split count differs from the approved split")
    ranked = max(
        report["candidates"],
        key=lambda item: (
            float(item["validation_best_threshold"]["f1"]),
            float(item["validation_pr_auc"]),
            float(item["validation_best_threshold"]["recall"]),
            float(item["validation_best_threshold"]["precision"]),
        ),
    )
    if ranked["name"] != candidate["name"]:
        raise ValueError("the saved validation selection rule does not select the Decision Tree")
    return {
        "original_report": str(Path(original_report_path).resolve()),
        "input_path": report["input_path"],
        "candidate": {**candidate, "parameters": EXPECTED_PARAMETERS},
        "threshold": threshold,
        "train_counts": {key: int(value) for key, value in train_count.items()},
        "split_counts": report["split_counts"],
        "split_periods": report["split_periods"],
        "feature_count": int(report["feature_count"]),
    }


def run_reconstruction(
    original_report_path: str,
    output_report_path: str,
) -> dict[str, Any]:
    """Refit only the selected tree, score test rows once, and save metrics."""
    output_path = Path(output_report_path)
    if output_path.exists():
        raise FileExistsError(f"refusing to overwrite recovery report: {output_path}")
    spec = reconstruction_spec(original_report_path)
    train_start, train_end = DATE_SPLITS["train"]
    test_start, test_end = DATE_SPLITS["test"]
    spark = (
        SparkSession.builder.appName("FlightDelayReconstructedTreeEvaluation")
        .config("spark.master", "spark://spark-master:7077")
        .config("spark.cores.max", "1")
        .config("spark.sql.catalogImplementation", "in-memory")
        .config("spark.sql.hive.metastore.jars", "builtin")
        .config("spark.sql.shuffle.partitions", "16")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    started = datetime.now(timezone.utc)
    scored = None
    try:
        curated = spark.read.parquet(spec["input_path"])

        # Training stage touches only January–August rows.
        train_raw = curated.filter(
            F.col("is_ml_eligible")
            & F.col("flight_date").between(
                F.lit(train_start).cast("date"), F.lit(train_end).cast("date")
            )
        )
        train_data = prepare_ml_training_data(train_raw)
        actual_train_rows = train_data.count()
        if actual_train_rows != EXPECTED_TRAIN_ROWS:
            raise ValueError(
                f"training split changed: expected {EXPECTED_TRAIN_ROWS}, got {actual_train_rows}"
            )

        preprocessing_started = time.perf_counter()
        preprocessing_model = build_feature_pipeline().fit(train_data)
        preprocessing_seconds = time.perf_counter() - preprocessing_started
        prepared_train = preprocessing_model.transform(train_data)
        feature_count = int(prepared_train.select("features").first()["features"].size)
        if feature_count != spec["feature_count"]:
            raise ValueError(
                f"feature pipeline changed: report has {spec['feature_count']}, got {feature_count}"
            )

        weights = balanced_class_weights(
            {
                0: spec["train_counts"]["not_delayed"],
                1: spec["train_counts"]["delayed"],
            }
        )
        weighted_train = with_class_weights(prepared_train, weights)
        tree = DecisionTreeClassifier(**spec["candidate"]["parameters"])
        classifier_started = time.perf_counter()
        tree_model = tree.fit(weighted_train)
        classifier_seconds = time.perf_counter() - classifier_started
        training_seconds = time.perf_counter() - preprocessing_started

        # One model transform of November–December predictions. All metrics
        # below derive from this narrow cached score frame; no prediction file
        # or model artifact is created.
        test_raw = curated.filter(
            F.col("is_ml_eligible")
            & F.col("flight_date").between(
                F.lit(test_start).cast("date"), F.lit(test_end).cast("date")
            )
        )
        test_data = prepare_ml_training_data(test_raw)
        evaluation_started = time.perf_counter()
        scored = tree_model.transform(preprocessing_model.transform(test_data)).select(
            ML_LABEL_COLUMN, "rawPrediction", "probability"
        ).persist(StorageLevel.MEMORY_AND_DISK)
        rows_scored = scored.count()
        expected_test_rows = int(spec["split_counts"]["test"]["rows"])
        if rows_scored != expected_test_rows:
            raise ValueError(
                f"test split changed: expected {expected_test_rows}, got {rows_scored}"
            )
        threshold = float(spec["threshold"])
        confusion_metrics = threshold_metrics(scored, (threshold,))[0]
        ranking_metrics = auc_metrics(scored)
        evaluation_seconds = time.perf_counter() - evaluation_started
        metrics = {**confusion_metrics, **ranking_metrics}

        result = {
            "status": "reconstructed_model_evaluation_complete",
            "model_identity": "reconstructed exact-configuration refit; not the original fitted model",
            "original_test_evaluation": "occurred once; its metrics were lost after local serialization failed",
            "original_model_and_driver": "unavailable; fitted tree was not preserved and original driver container was removed",
            "recovery_test_evaluation": (
                "second model evaluation on the November–December 2015 test partition; "
                "the initial split-count audit had already counted rows and labels "
                "across all splits, including test"
            ),
            "selection": {
                "candidate": spec["candidate"]["name"],
                "validation_selection_unchanged": True,
                "validation_f1": spec["candidate"]["validation_best_threshold"]["f1"],
                "validation_threshold": threshold,
                "threshold_tuned_on_test": False,
            },
            "configuration": {
                **spec["candidate"]["parameters"],
                "threshold": threshold,
                "training_period": [train_start, train_end],
                "test_period": [test_start, test_end],
                "training_rows": actual_train_rows,
                "weighting_strategy": "inverse frequency: N_train / (2 * class_count), no resampling",
                "class_weights": {str(key): value for key, value in weights.items()},
                "feature_count": feature_count,
                "preprocessing": "jobs.ml.feature_pipeline.build_feature_pipeline fitted on training rows only",
                "eligibility_and_projection": "ETL is_ml_eligible plus select_ml_training_data feature allowlist",
            },
            "durations_seconds": {
                "preprocessing_fit": round(preprocessing_seconds, 3),
                "classifier_fit": round(classifier_seconds, 3),
                "training_total": round(training_seconds, 3),
                "test_evaluation": round(evaluation_seconds, 3),
            },
            "test_metrics": metrics,
            "test_rows_scored": rows_scored,
            "original_report": spec["original_report"],
            "input_path": spec["input_path"],
            "completed_utc": datetime.now(timezone.utc).isoformat(),
            "writes": {"model": False, "predictions": False, "hdfs": False},
        }
        output_path.parent.mkdir(parents=True, exist_ok=True)
        # Exclusive create protects the original report and any earlier recovery.
        with output_path.open("x", encoding="utf-8") as stream:
            json.dump(result, stream, indent=2, sort_keys=True)
            stream.write("\n")
        print("RECONSTRUCTED_EVALUATION=" + json.dumps(result, sort_keys=True), flush=True)
        return result
    finally:
        if scored is not None:
            scored.unpersist(blocking=True)
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--original-report", required=True)
    parser.add_argument("--output-report", required=True)
    args = parser.parse_args()
    run_reconstruction(args.original_report, args.output_report)


if __name__ == "__main__":
    main()
