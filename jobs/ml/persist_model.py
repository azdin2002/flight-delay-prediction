#!/usr/bin/env python3
"""Validate and atomically persist an already-fitted selected PipelineModel.

The command never fits a model. Model fitting is a separate, explicitly gated
training-only operation in ``refit_selected_tree.py``.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import numpy as np
from pyspark.ml import PipelineModel
from pyspark.ml.classification import DecisionTreeClassificationModel
from pyspark.ml.feature import OneHotEncoderModel, StandardScalerModel, StringIndexerModel, VectorAssembler
from pyspark.sql import SparkSession, functions as F

from jobs.ml.feature_pipeline import prepare_ml_training_data
from jobs.ml.model_manifest import (
    EXPECTED_PARAMETERS,
    MODEL_VERSION,
    adapt_report_files,
    build_manifest,
    manifest_json,
    validate_manifest,
)
from jobs.ml.model_utils import (
    hdfs_file_inventory,
    hdfs_path_exists,
    hdfs_sibling_staging_path,
    load_pipeline_model,
    promote_hdfs_path,
    read_hdfs_json,
    write_hdfs_json,
)


DEFAULT_DESTINATION = (
    "hdfs://namenode:9000/flight-delay/models/arrival_delay_pipeline/"
    "reconstructed_v1_20261125"
)
MANIFEST_FILENAME = "_MODEL_MANIFEST.json"


def validate_fitted_model(model: PipelineModel, manifest: dict[str, Any]) -> None:
    """Fail closed unless the artifact is the complete fitted eight-stage tree."""
    validate_manifest(manifest)
    if len(model.stages) != 8:
        raise ValueError(f"expected 7 fitted preprocessing stages and one classifier; got {len(model.stages)}")
    classifier = model.stages[-1]
    if not isinstance(classifier, DecisionTreeClassificationModel):
        raise ValueError("persisted pipeline must end with a fitted DecisionTreeClassificationModel")
    expected = manifest["model"]["parameters"]
    for name in EXPECTED_PARAMETERS:
        getter = getattr(classifier, f"get{name[0].upper()}{name[1:]}", None)
        if getter is not None:
            actual = getter()
        elif classifier.hasParam(name):
            actual = classifier.getOrDefault(name)
        else:
            raise ValueError(f"fitted Decision Tree does not expose required parameter {name}")
        if actual != expected[name]:
            raise ValueError(f"fitted Decision Tree parameter {name} differs from the manifest")
    indexers = model.stages[:3]
    encoder, numeric_assembler, scaler, feature_assembler = model.stages[3:7]
    if not all(isinstance(stage, StringIndexerModel) for stage in indexers):
        raise ValueError("pipeline is missing the three fitted categorical StringIndexer stages")
    if [stage.getInputCol() for stage in indexers] != [
        "airline", "origin_airport", "destination_airport"
    ] or [stage.getOutputCol() for stage in indexers] != [
        "airline__index", "origin_airport__index", "destination_airport__index"
    ] or any(stage.getHandleInvalid() != "keep" for stage in indexers):
        raise ValueError("fitted StringIndexer stages differ from the leakage-safe feature contract")
    if (
        not isinstance(encoder, OneHotEncoderModel)
        or encoder.getHandleInvalid() != "keep"
        or encoder.getDropLast()
        or encoder.getInputCols() != ["airline__index", "origin_airport__index", "destination_airport__index"]
        or encoder.getOutputCols() != ["airline__onehot", "origin_airport__onehot", "destination_airport__onehot"]
    ):
        raise ValueError("fitted one-hot encoder differs from the feature contract")
    if not isinstance(numeric_assembler, VectorAssembler) or numeric_assembler.getInputCols() != [
        "month", "day", "day_of_week", "scheduled_hour", "scheduled_minute", "distance"
    ] or numeric_assembler.getOutputCol() != "numeric_features":
        raise ValueError("numeric assembler differs from the ETL feature order")
    if (
        not isinstance(scaler, StandardScalerModel)
        or scaler.getWithMean()
        or not scaler.getWithStd()
        or scaler.getInputCol() != "numeric_features"
        or scaler.getOutputCol() != "scaled_numeric_features"
    ):
        raise ValueError("fitted numeric scaler differs from the saved feature contract")
    if (
        not isinstance(feature_assembler, VectorAssembler)
        or feature_assembler.getOutputCol() != "features"
        or feature_assembler.getInputCols() != [
            "airline__onehot", "origin_airport__onehot", "destination_airport__onehot",
            "scaled_numeric_features",
        ]
    ):
        raise ValueError("final feature assembler is missing or misconfigured")
    expected_vector_size = manifest["features"]["assembled_vector_size"]
    actual_vector_size = getattr(classifier, "numFeatures", None)
    if actual_vector_size is not None and int(actual_vector_size) != expected_vector_size:
        raise ValueError("fitted classifier feature vector size differs from the manifest")


def _deterministic_validation_sample(spark: SparkSession, input_path: str):
    """Read only the original Sep–Oct validation period for reload checking."""
    source = spark.read.parquet(input_path)
    validation = source.filter(
        F.col("month").between(9, 10)
        & F.col("is_ml_eligible")
        & F.col("flight_date").between(
            F.lit("2015-09-01").cast("date"), F.lit("2015-10-31").cast("date")
        )
    )
    return prepare_ml_training_data(validation).orderBy(
        "flight_date", "airline", "origin_airport", "destination_airport", "scheduled_hour", "scheduled_minute"
    ).limit(50)


def _scored_values(model: PipelineModel, sample) -> list[tuple[float, ...]]:
    rows = model.transform(sample).select("probability", "prediction").collect()
    return [
        tuple(float(value) for value in row["probability"].toArray())
        + (float(row["prediction"]),)
        for row in rows
    ]


def persist_selected_pipeline(
    training_report_path: str,
    reconstructed_report_path: str,
    local_model_path: str,
    destination: str = DEFAULT_DESTINATION,
    *,
    write_authorized: bool = False,
    spark: SparkSession | None = None,
    source_code_commit: str | None = None,
) -> dict[str, Any]:
    """Persist an existing fitted model only after explicit authorization.

    A unique staging directory is retained on failure. The final version is
    created by a same-filesystem rename only after the manifest and reload
    validation pass. No candidate is fit in this function.
    """
    if write_authorized is not True:
        raise PermissionError("model persistence requires explicit approval")
    if not destination.startswith("hdfs://"):
        raise ValueError("model destination must be an explicit hdfs:// URI")
    if destination.rstrip("/") != DEFAULT_DESTINATION:
        raise ValueError(f"model destination must be the immutable version path {DEFAULT_DESTINATION}")
    if os.environ.get("HADOOP_USER_NAME") != "hadoop":
        raise PermissionError("model write must use the existing hadoop HDFS identity")
    if local_model_path.startswith("hdfs://"):
        raise ValueError("model input must be a local fitted PipelineModel; HDFS refit/loading is not supported")

    normalized = adapt_report_files(
        training_report_path,
        reconstructed_report_path,
        source_code_commit=source_code_commit or "c20eca670cca26fbbc4ee480757e364ef158873d",
    )
    versions = {
        "spark": "unknown",
        "python": sys.version.split()[0],
        "numpy": np.__version__,
    }
    created_spark = spark is None
    if spark is None:
        spark = (
            SparkSession.builder.appName("FlightDelayModelPersistence")
            .config("spark.cores.max", "1")
            .config("spark.executorEnv.HADOOP_USER_NAME", "hadoop")
            .config("spark.sql.catalogImplementation", "in-memory")
            .config("spark.sql.hive.metastore.jars", "builtin")
            .config("spark.sql.shuffle.partitions", "16")
            .getOrCreate()
        )
    try:
        versions["spark"] = spark.version
        manifest = build_manifest(normalized, software_versions=versions)
        manifest["created_utc"] = datetime.now(timezone.utc).isoformat()
        validate_manifest(manifest)

        if hdfs_path_exists(spark, destination):
            raise FileExistsError(f"refusing to overwrite existing model: {destination}")
        model = PipelineModel.load(Path(local_model_path).resolve().as_uri())
        validate_fitted_model(model, manifest)

        staging = hdfs_sibling_staging_path(spark, destination)
        model_path = staging.rstrip("/") + "/model"
        manifest_path = staging.rstrip("/") + "/" + MANIFEST_FILENAME
        model.write().save(model_path)

        inventory = hdfs_file_inventory(spark, model_path)
        if not inventory:
            raise RuntimeError(f"staged model artifact is empty; staging retained at {staging}")
        restored = load_pipeline_model(model_path)
        validate_fitted_model(restored, manifest)
        sample = _deterministic_validation_sample(
            spark, normalized["training"]["input_path"]
        )
        original_scores = _scored_values(model, sample)
        restored_scores = _scored_values(restored, sample)
        if not original_scores or original_scores != restored_scores:
            raise RuntimeError(f"reloaded model failed deterministic validation comparison; staging retained at {staging}")

        manifest["artifact"] = {
            "model_relative_path": "model",
            "files": inventory,
            "validation_sample_rows": len(restored_scores),
            "reloaded_probabilities_match": True,
        }
        validate_manifest(manifest)
        write_hdfs_json(spark, manifest_path, manifest)
        if read_hdfs_json(spark, manifest_path) != manifest:
            raise RuntimeError(f"staged manifest failed read-back validation; staging retained at {staging}")
        promote_hdfs_path(spark, staging, destination)
        return {
            "model_path": destination + "/model",
            "manifest_path": destination.rstrip("/") + "/" + MANIFEST_FILENAME,
            "model_version": MODEL_VERSION,
            "threshold": manifest["model"]["threshold"],
            "validation_sample_rows": len(restored_scores),
            "reloaded_probabilities_match": True,
            "artifact_files": inventory,
        }
    finally:
        if created_spark:
            spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--training-report", required=True)
    parser.add_argument("--reconstructed-report", required=True)
    parser.add_argument("--local-model-path", required=True)
    parser.add_argument("--destination", default=DEFAULT_DESTINATION)
    parser.add_argument("--source-code-commit")
    parser.add_argument("--write-hdfs", action="store_true")
    args = parser.parse_args()
    result = persist_selected_pipeline(
        args.training_report,
        args.reconstructed_report,
        args.local_model_path,
        args.destination,
        write_authorized=args.write_hdfs,
        source_code_commit=args.source_code_commit,
    )
    print("PERSISTENCE_RESULT=" + json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
