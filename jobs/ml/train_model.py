#!/usr/bin/env python3
"""Train, compare and evaluate bounded Spark MLlib flight classifiers."""

from __future__ import annotations

import argparse
import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pyspark.ml import PipelineModel
from pyspark.ml.classification import (
    DecisionTreeClassifier,
    LogisticRegression,
    RandomForestClassifier,
)
from pyspark.sql import DataFrame, SparkSession, functions as F

from jobs.etl.transform_flights import ML_LABEL_COLUMN
from jobs.ml.evaluate_model import (
    auc_metrics,
    majority_baseline_metrics,
    select_f1_threshold,
    threshold_metrics,
)
from jobs.ml.feature_pipeline import (
    build_feature_pipeline,
    feature_names_from_preprocessor,
    prepare_ml_training_data,
)
from jobs.ml.model_utils import (
    DATE_SPLITS,
    balanced_class_weights,
    with_class_weights,
)


DEFAULT_INPUT_PATH = (
    "hdfs://namenode:9000/flight-delay/processed/flights_partitioned/"
)
EXPECTED_SPLIT_COUNTS = {
    "train": {"rows": 3_836_893, "delayed": 747_836, "not_delayed": 3_089_057},
    "validation": {"rows": 945_031, "delayed": 114_773, "not_delayed": 830_258},
    "test": {"rows": 932_084, "delayed": 160_889, "not_delayed": 771_195},
}


def _count_expression(
    split_name: str,
    predicate: F.Column,
    label: int | None = None,
) -> F.Column:
    condition = predicate
    if label is not None:
        condition = condition & (F.col(ML_LABEL_COLUMN) == label)
    return F.sum(F.when(condition, 1).otherwise(0)).cast("long").alias(
        f"{split_name}_{'rows' if label is None else 'delayed' if label == 1 else 'not_delayed'}"
    )


def audit_split_counts(curated: DataFrame) -> dict[str, dict[str, int]]:
    """Revalidate all chronological split sizes in one narrow Parquet scan."""
    eligible = curated.filter(F.col("is_ml_eligible")).select(
        "flight_date", ML_LABEL_COLUMN
    )
    predicates = {
        name: F.col("flight_date").between(
            F.lit(start).cast("date"), F.lit(end).cast("date")
        )
        for name, (start, end) in DATE_SPLITS.items()
    }
    expressions = [_count_expression(name, pred) for name, pred in predicates.items()]
    for name, predicate in predicates.items():
        expressions.extend(
            (_count_expression(name, predicate, 1), _count_expression(name, predicate, 0))
        )
    row = eligible.agg(*expressions).first().asDict()
    result = {}
    for name in DATE_SPLITS:
        result[name] = {
            "rows": int(row[f"{name}_rows"] or 0),
            "delayed": int(row[f"{name}_delayed"] or 0),
            "not_delayed": int(row[f"{name}_not_delayed"] or 0),
        }
    return result


def make_balanced_weights(counts: dict[str, int]) -> dict[int, float]:
    return balanced_class_weights(
        {0: int(counts["not_delayed"]), 1: int(counts["delayed"])}
    )


def _training_rows(data: DataFrame, balanced: bool, weights: dict[int, float]) -> DataFrame:
    if balanced:
        return with_class_weights(data, weights)
    return data


def _candidate_estimators(include_random_forest: bool) -> list[tuple[str, Any, bool, dict[str, Any]]]:
    candidates: list[tuple[str, Any, bool, dict[str, Any]]] = []
    logistic_specs = (
        ("logistic_unweighted_r0_01", False, 0.01),
        ("logistic_balanced_r0_01", True, 0.01),
        ("logistic_balanced_r0_1", True, 0.1),
    )
    for name, balanced, reg_param in logistic_specs:
        params: dict[str, Any] = {
            "featuresCol": "features",
            "labelCol": ML_LABEL_COLUMN,
            "maxIter": 20,
            "regParam": reg_param,
            "elasticNetParam": 0.0,
            "tol": 1e-4,
            "maxBlockSizeInMB": 8.0,
            "aggregationDepth": 2,
            "standardization": False,
        }
        if balanced:
            params["weightCol"] = "class_weight"
        candidates.append((name, LogisticRegression(**params), balanced, params.copy()))

    tree_params: dict[str, Any] = {
        "featuresCol": "features",
        "labelCol": ML_LABEL_COLUMN,
        "maxDepth": 6,
        "maxBins": 32,
        "minInstancesPerNode": 100,
        "impurity": "gini",
        "seed": 20261124,
        "weightCol": "class_weight",
    }
    candidates.append(
        ("decision_tree_balanced_d6", DecisionTreeClassifier(**tree_params), True, tree_params.copy())
    )

    if include_random_forest:
        forest_params: dict[str, Any] = {
            "featuresCol": "features",
            "labelCol": ML_LABEL_COLUMN,
            "numTrees": 10,
            "maxDepth": 6,
            "maxBins": 32,
            "minInstancesPerNode": 100,
            "featureSubsetStrategy": "sqrt",
            "subsamplingRate": 0.7,
            "seed": 20261124,
            "weightCol": "class_weight",
        }
        candidates.append(
            (
                "random_forest_balanced_10_d6",
                RandomForestClassifier(**forest_params),
                True,
                forest_params.copy(),
            )
        )
    return candidates


def _scored_data(model: Any, data: DataFrame) -> DataFrame:
    return model.transform(data).select(
        ML_LABEL_COLUMN,
        "rawPrediction",
        "probability",
    )


def _feature_count(data: DataFrame) -> int:
    return int(data.select("features").first()["features"].size)


def _write_json_report(path: str | None, value: dict[str, Any]) -> None:
    if path is None:
        return
    if path.startswith(("hdfs://", "s3://", "abfs://")):
        raise ValueError("experiment report must be written to a local temporary path")
    Path(path).write_text(json.dumps(value, indent=2, sort_keys=True), encoding="utf-8")


def _feature_importance(
    classifier_model: Any, feature_names: list[str]
) -> list[dict[str, Any]]:
    if hasattr(classifier_model, "coefficients"):
        values = classifier_model.coefficients.toArray().tolist()
        importance_type = "signed_logistic_coefficient"
    elif hasattr(classifier_model, "featureImportances"):
        values = classifier_model.featureImportances.toArray().tolist()
        importance_type = "tree_feature_importance"
    else:
        return []
    records = [
        {
            "feature": name,
            "importance": float(value),
            "importance_type": importance_type,
        }
        for name, value in zip(feature_names, values)
    ]
    return sorted(records, key=lambda record: abs(record["importance"]), reverse=True)


def run_training(
    input_path: str,
    include_random_forest: bool = False,
    report_path: str | None = None,
) -> dict[str, Any]:
    """Train on January–August, select on September–October, test once."""
    if report_path is not None and Path(report_path).exists():
        raise FileExistsError(f"refusing to overwrite experiment report: {report_path}")

    spark = (
        SparkSession.builder.appName("FlightDelayMLStageC")
        .config("spark.cores.max", "1")
        .config("spark.sql.catalogImplementation", "in-memory")
        .config("spark.sql.hive.metastore.jars", "builtin")
        .config("spark.sql.shuffle.partitions", "16")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    started = datetime.now(timezone.utc)
    report: dict[str, Any] = {
        "status": "running",
        "started_utc": started.isoformat(),
        "input_path": input_path,
        "split_periods": DATE_SPLITS,
        "candidates": [],
    }
    try:
        curated = spark.read.parquet(input_path)
        split_counts = audit_split_counts(curated)
        report["split_counts"] = split_counts
        _write_json_report(report_path, report)
        if split_counts != EXPECTED_SPLIT_COUNTS:
            raise ValueError(
                "live chronological split counts changed; refusing model selection: "
                + json.dumps(split_counts, sort_keys=True)
            )

        eligible_splits = {
            name: curated.filter(
                F.col("is_ml_eligible")
                & F.col("flight_date").between(
                    F.lit(DATE_SPLITS[name][0]).cast("date"),
                    F.lit(DATE_SPLITS[name][1]).cast("date"),
                )
            )
            for name in DATE_SPLITS
        }
        feature_splits = {
            name: prepare_ml_training_data(data)
            for name, data in eligible_splits.items()
        }

        preprocessor_started = time.perf_counter()
        preprocessing_model = build_feature_pipeline().fit(feature_splits["train"])
        preprocessing_seconds = time.perf_counter() - preprocessor_started
        transformed = {
            name: preprocessing_model.transform(data)
            for name, data in feature_splits.items()
        }
        num_features = _feature_count(transformed["train"])
        feature_names = feature_names_from_preprocessor(preprocessing_model)
        if len(feature_names) != num_features:
            raise ValueError(
                f"feature-name mapping has {len(feature_names)} names for {num_features} features"
            )

        weights = make_balanced_weights(split_counts["train"])
        baseline = majority_baseline_metrics(
            {
                0: split_counts["validation"]["not_delayed"],
                1: split_counts["validation"]["delayed"],
            }
        )
        report["baseline_validation"] = baseline
        report["feature_count"] = num_features
        report["preprocessing_fit_split"] = "train"
        report["preprocessing_fit_seconds"] = round(preprocessing_seconds, 3)
        _write_json_report(report_path, report)

        candidate_results = []
        candidate_models = {}
        for name, estimator, balanced, parameters in _candidate_estimators(
            include_random_forest
        ):
            model_input = _training_rows(transformed["train"], balanced, weights)
            train_started = time.perf_counter()
            model = estimator.fit(model_input)
            training_seconds = time.perf_counter() - train_started

            validation_predictions = _scored_data(model, transformed["validation"])
            threshold_grid = threshold_metrics(validation_predictions)
            best_threshold = select_f1_threshold(threshold_grid)
            ranked_metrics = auc_metrics(validation_predictions)
            candidate = {
                "name": name,
                "parameters": parameters,
                "class_weighted": balanced,
                "training_rows": split_counts["train"]["rows"],
                "training_seconds": round(training_seconds, 3),
                "validation_at_0_5": next(
                    metric for metric in threshold_grid if metric["threshold"] == 0.5
                ),
                "validation_best_threshold": best_threshold,
                "threshold_grid": threshold_grid,
                "validation_roc_auc": ranked_metrics["roc_auc"],
                "validation_pr_auc": ranked_metrics["pr_auc"],
            }
            candidate_results.append(candidate)
            report["candidates"] = candidate_results
            _write_json_report(report_path, report)
            candidate_models[name] = model
            print(
                "CANDIDATE_RESULT="
                + json.dumps(
                    {
                        key: value
                        for key, value in candidate.items()
                        if key != "threshold_grid"
                    },
                    sort_keys=True,
                ),
                flush=True,
            )

        selected_result = max(
            candidate_results,
            key=lambda item: (
                float(item["validation_best_threshold"]["f1"]),
                float(item["validation_pr_auc"]),
                float(item["validation_best_threshold"]["recall"]),
                float(item["validation_best_threshold"]["precision"]),
            ),
        )
        selected_name = selected_result["name"]
        selected_threshold = float(selected_result["validation_best_threshold"]["threshold"])
        selected_classifier = candidate_models[selected_name]
        feature_importance = _feature_importance(selected_classifier, feature_names)

        # The test partition is first scored after the model and threshold are frozen.
        test_predictions = _scored_data(selected_classifier, transformed["test"])
        test_confusion = next(
            metric
            for metric in threshold_metrics(test_predictions, (selected_threshold,))
        )
        test_metrics = {**test_confusion, **auc_metrics(test_predictions)}
        report.update(
            {
                "selected_candidate": selected_name,
                "selected_threshold": selected_threshold,
                "final_test_metrics": test_metrics,
                "feature_importance_top_30": feature_importance[:30],
                "status": "final_test_metrics_recorded_persistence_pending_approval",
            }
        )
        _write_json_report(report_path, report)

        complete_pipeline = PipelineModel(
            stages=[*preprocessing_model.stages, selected_classifier]
        )
        sample = feature_splits["validation"].orderBy(
            "year", "month", "day", "airline", "flight_number",
            "origin_airport", "destination_airport", "scheduled_departure",
        ).limit(20)
        original_output = complete_pipeline.transform(sample).select(
            "probability", "prediction"
        ).collect()
        repeated_output = complete_pipeline.transform(sample).select(
            "probability", "prediction"
        ).collect()
        reproducible = len(original_output) == len(repeated_output) and all(
            left["prediction"] == right["prediction"]
            and left["probability"] == right["probability"]
            for left, right in zip(original_output, repeated_output)
        )
        if not reproducible:
            raise RuntimeError("repeated in-memory pipeline predictions did not reproduce")

        metadata = {
            "model_version": "v1_20261124",
            "training_timestamp_utc": started.isoformat(),
            "input_path": input_path,
            "split_periods": DATE_SPLITS,
            "split_counts": split_counts,
            "feature_columns": list(feature_splits["train"].columns[:-1]),
            "label_column": ML_LABEL_COLUMN,
            "feature_count": num_features,
            "feature_importance_top_30": feature_importance[:30],
            "preprocessing_fit_split": "train",
            "preprocessing_fit_seconds": round(preprocessing_seconds, 3),
            "baseline_validation": baseline,
            "candidates": candidate_results,
            "selected_candidate": selected_name,
            "selected_threshold": selected_threshold,
            "final_test_metrics": test_metrics,
            "in_memory_pipeline_reproducible": reproducible,
            "hdfs_persistence": "pending_explicit_approval",
        }
        report.update(metadata)
        report["status"] = "evaluation_complete_persistence_pending_approval"
        _write_json_report(report_path, report)
        concise = {
            key: value
            for key, value in metadata.items()
            if key != "candidates"
        }
        concise["candidate_validation_summary"] = [
            {
                key: value
                for key, value in candidate.items()
                if key not in {"threshold_grid", "parameters"}
            }
            for candidate in candidate_results
        ]
        print("TRAINING_RESULT=" + json.dumps(concise, sort_keys=True), flush=True)
        return metadata
    except Exception as error:
        report["status"] = "failed"
        report["error"] = f"{type(error).__name__}: {error}"
        _write_json_report(report_path, report)
        raise
    finally:
        spark.stop()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-path", default=DEFAULT_INPUT_PATH)
    parser.add_argument("--report-path")
    parser.add_argument(
        "--include-random-forest",
        action="store_true",
        help="add the bounded 10-tree candidate after confirming worker headroom",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    run_training(
        input_path=args.input_path,
        include_random_forest=args.include_random_forest,
        report_path=args.report_path,
    )


if __name__ == "__main__":
    main()
