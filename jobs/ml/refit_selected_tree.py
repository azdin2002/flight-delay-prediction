#!/usr/bin/env python3
"""Authorized training-only refit for the selected reconstructed Decision Tree.

This separate operation never loads or evaluates the November–December test
partition. It writes a local PipelineModel for the separately gated HDFS
model-persistence step.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from pyspark.ml import PipelineModel
from pyspark.ml.classification import DecisionTreeClassifier
from pyspark.sql import SparkSession, functions as F

from jobs.ml.feature_pipeline import build_feature_pipeline, prepare_ml_training_data
from jobs.ml.model_manifest import adapt_report_files
from jobs.ml.model_utils import with_class_weights


def refit_selected_tree(
    training_report_path: str,
    reconstructed_report_path: str,
    local_model_path: str,
    *,
    training_authorized: bool = False,
    spark: SparkSession | None = None,
) -> dict:
    """Fit exactly the selected tree on train-period rows and save locally."""
    if training_authorized is not True:
        raise PermissionError("training-only model refit requires explicit approval")
    if local_model_path.startswith("hdfs://"):
        raise ValueError("refit output must be a local filesystem path")
    output = Path(local_model_path)
    if output.exists():
        raise FileExistsError(f"refusing to overwrite local model: {output}")

    normalized = adapt_report_files(training_report_path, reconstructed_report_path)
    created_spark = spark is None
    if spark is None:
        spark = (
            SparkSession.builder.appName("FlightDelaySelectedTreeTrainingOnlyRefit")
            .config("spark.cores.max", "1")
            .config("spark.sql.catalogImplementation", "in-memory")
            .config("spark.sql.hive.metastore.jars", "builtin")
            .config("spark.sql.shuffle.partitions", "16")
            .getOrCreate()
        )
    try:
        source = spark.read.parquet(normalized["training"]["input_path"])
        # month is a physical input partition. This prunes months 9–12 before
        # the date and eligibility filters and excludes reserved test files.
        training = prepare_ml_training_data(
            source.filter(
                F.col("month").between(1, 8)
                & F.col("is_ml_eligible")
                & F.col("flight_date").between(
                    F.lit("2015-01-01").cast("date"),
                    F.lit("2015-08-31").cast("date"),
                )
            )
        )
        observed = {
            int(row["is_delayed"]): int(row["count"])
            for row in training.groupBy("is_delayed").count().collect()
            if row["is_delayed"] is not None
        }
        expected_counts = normalized["training"]["class_counts"]
        expected = {
            0: expected_counts["not_delayed"],
            1: expected_counts["delayed"],
        }
        if observed != expected or sum(observed.values()) != normalized["training"]["rows"]:
            raise ValueError(
                "training-only rows or class counts differ from the preserved report; refusing to fit"
            )
        weights = normalized["training"]["class_weights"]
        weighted = with_class_weights(
            training,
            {0: weights["0"], 1: weights["1"]},
        )
        preprocessing = build_feature_pipeline().fit(weighted)
        transformed = preprocessing.transform(weighted)
        classifier = DecisionTreeClassifier(**normalized["model"]["parameters"])
        classifier_model = classifier.fit(transformed)
        model = PipelineModel(stages=[*preprocessing.stages, classifier_model])

        output.parent.mkdir(parents=True, exist_ok=True)
        model.write().save(output.resolve().as_uri())
        return {
            "local_model_path": str(output.resolve()),
            "model_version": normalized["model"]["version"],
            "training_period": normalized["periods"]["training"],
            "test_period_accessed": False,
            "pipeline_stages": len(model.stages),
        }
    finally:
        if created_spark:
            spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--training-report", required=True)
    parser.add_argument("--reconstructed-report", required=True)
    parser.add_argument("--local-model-path", required=True)
    parser.add_argument("--train-approved", action="store_true")
    args = parser.parse_args()
    result = refit_selected_tree(
        args.training_report,
        args.reconstructed_report,
        args.local_model_path,
        training_authorized=args.train_approved,
    )
    print("REFIT_RESULT=" + json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
