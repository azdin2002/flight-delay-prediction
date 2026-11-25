#!/usr/bin/env python3
"""Persist the frozen selected pipeline after the user approval gate."""

from __future__ import annotations

import argparse
import json
import os

from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession, functions as F

from jobs.ml.feature_pipeline import build_feature_pipeline, prepare_ml_training_data
from jobs.ml.model_utils import (
    DATE_SPLITS,
    balanced_class_weights,
    hdfs_path_exists,
    load_pipeline_model,
    save_pipeline_hdfs,
    with_class_weights,
)
from jobs.ml.train_model import _candidate_estimators


def persist_selected_pipeline(
    selection_report_path: str,
    destination: str,
    *,
    write_authorized: bool = False,
) -> dict:
    if write_authorized is not True:
        raise PermissionError("model persistence requires explicit approval")
    if not destination.startswith("hdfs://"):
        raise ValueError("model destination must be an explicit hdfs:// URI")
    if os.environ.get("HADOOP_USER_NAME") != "hadoop":
        raise PermissionError("model write must use the existing hadoop HDFS identity")

    with open(selection_report_path, encoding="utf-8") as report_file:
        report = json.load(report_file)
    if not report.get("selected_candidate") or not report.get("selected_threshold"):
        raise ValueError("selection report is missing the frozen model or threshold")
    if "final_test_metrics" not in report:
        raise ValueError("selection report is missing final test metrics")

    spark = (
        SparkSession.builder.appName("FlightDelayMLStageEModelPersistence")
        .config("spark.cores.max", "1")
        .config("spark.executorEnv.HADOOP_USER_NAME", "hadoop")
        .config("spark.sql.catalogImplementation", "in-memory")
        .config("spark.sql.hive.metastore.jars", "builtin")
        .config("spark.sql.shuffle.partitions", "16")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        if hdfs_path_exists(spark, destination):
            raise FileExistsError(f"refusing to overwrite existing model: {destination}")

        name = report["selected_candidate"]
        include_forest = name.startswith("random_forest_")
        matching = [
            (candidate_name, estimator, balanced, params)
            for candidate_name, estimator, balanced, params in _candidate_estimators(
                include_random_forest=include_forest
            )
            if candidate_name == name
        ]
        if len(matching) != 1:
            raise ValueError(f"unsupported frozen candidate: {name}")
        _, estimator, balanced, _ = matching[0]

        curated = spark.read.parquet(report["input_path"])
        start, end = DATE_SPLITS["train"]
        training = prepare_ml_training_data(
            curated.filter(
                F.col("is_ml_eligible")
                & F.col("flight_date").between(
                    F.lit(start).cast("date"), F.lit(end).cast("date")
                )
            )
        )
        preprocessing_model = build_feature_pipeline().fit(training)
        transformed_training = preprocessing_model.transform(training)
        if balanced:
            counts = report["split_counts"]["train"]
            weights = balanced_class_weights(
                {0: counts["not_delayed"], 1: counts["delayed"]}
            )
            transformed_training = with_class_weights(transformed_training, weights)
        classifier_model = estimator.fit(transformed_training)
        full_model = PipelineModel(
            stages=[*preprocessing_model.stages, classifier_model]
        )

        save_pipeline_hdfs(
            full_model,
            spark,
            destination,
            write_authorized=True,
        )
        sidecar_path = destination.rstrip("/") + "/training_metadata"
        if hdfs_path_exists(spark, sidecar_path):
            raise FileExistsError(f"refusing to overwrite model metadata: {sidecar_path}")
        spark.createDataFrame(
            [(json.dumps(report, sort_keys=True),)], "metadata_json string"
        ).write.mode("errorifexists").text(sidecar_path)

        loaded = load_pipeline_model(destination)
        validation_start, validation_end = DATE_SPLITS["validation"]
        validation = prepare_ml_training_data(
            curated.filter(
                F.col("is_ml_eligible")
                & F.col("flight_date").between(
                    F.lit(validation_start).cast("date"),
                    F.lit(validation_end).cast("date"),
                )
            )
        ).limit(20)
        original = full_model.transform(validation).select(
            "probability", "prediction"
        ).collect()
        restored = loaded.transform(validation).select(
            "probability", "prediction"
        ).collect()
        reproducible = len(original) == len(restored) and all(
            left["prediction"] == right["prediction"]
            and left["probability"] == right["probability"]
            for left, right in zip(original, restored)
        )
        if not reproducible:
            raise RuntimeError("reloaded HDFS pipeline did not reproduce validation predictions")
        return {
            "model_path": destination,
            "metadata_path": sidecar_path,
            "selected_candidate": name,
            "threshold": report["selected_threshold"],
            "validation_sample_rows": len(restored),
            "reloaded_predictions_reproducible": reproducible,
        }
    finally:
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--selection-report", required=True)
    parser.add_argument("--destination", required=True)
    parser.add_argument("--write-hdfs", action="store_true")
    args = parser.parse_args()
    result = persist_selected_pipeline(
        args.selection_report,
        args.destination,
        write_authorized=args.write_hdfs,
    )
    print("PERSISTENCE_RESULT=" + json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
