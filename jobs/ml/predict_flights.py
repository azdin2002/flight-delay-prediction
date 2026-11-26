#!/usr/bin/env python3
"""Generate one date-bounded, manifest-driven prediction batch."""

from __future__ import annotations

import argparse
import json
import os
from datetime import datetime, timezone

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, SparkSession, functions as F

from jobs.ml.feature_pipeline import prepare_ml_inference_data
from jobs.ml.model_manifest import MODEL_VERSION
from jobs.ml.model_utils import load_pipeline_model, read_hdfs_json
from jobs.ml.prediction_contract import (
    validate_batch_range,
    validate_identifier,
    validate_model_manifest,
)
from jobs.ml.prediction_storage import PREDICTION_COLUMNS, stage_prediction_batch_hdfs
from jobs.ml.prediction_storage import batch_destination


DEFAULT_INPUT_PATH = (
    "hdfs://namenode:9000/flight-delay/processed/"
    "flights_partitioned_source_id_v1/"
)
DEFAULT_OUTPUT_ROOT = "hdfs://namenode:9000/flight-delay/predictions/arrival_delay"
MODEL_ROOT = "hdfs://namenode:9000/flight-delay/models/arrival_delay_pipeline"
MANIFEST_FILENAME = "_MODEL_MANIFEST.json"
PREDICTION_OUTPUT_COLUMNS = PREDICTION_COLUMNS


def load_model_bundle(
    spark: SparkSession,
    model_path: str,
    expected_version: str,
) -> tuple[PipelineModel, dict, float]:
    """Load a complete pipeline and its authoritative threshold manifest."""
    if not model_path.startswith("hdfs://"):
        raise ValueError("model path must be an explicit hdfs:// URI")
    if model_path.rstrip("/") != f"{MODEL_ROOT}/{expected_version}":
        raise ValueError("model path must be the configured immutable version path")
    manifest = read_hdfs_json(spark, model_path.rstrip("/") + "/" + MANIFEST_FILENAME)
    threshold = validate_model_manifest(manifest, expected_version)
    model = load_pipeline_model(model_path.rstrip("/") + "/model")
    return model, manifest, threshold


def _bounded_source(curated: DataFrame, start_date: str, end_date: str) -> DataFrame:
    start, end = validate_batch_range(start_date, end_date)
    required = {"flight_date", "month", "is_valid_ml_predictors"}
    missing = sorted(required.difference(curated.columns))
    if missing:
        raise ValueError(f"curated data is missing batch prediction columns: {missing}")
    months = sorted(
        {
            (year, month)
            for year in range(start.year, end.year + 1)
            for month in range(1, 13)
            if (year, month) >= (start.year, start.month)
            and (year, month) <= (end.year, end.month)
        }
    )
    years = sorted({year for year, _ in months})
    month_numbers = sorted({month for _, month in months})
    if set(month_numbers).intersection({11, 12}):
        raise ValueError(
            "the existing month-partitioned curated source includes reserved test files in months 11–12; "
            "use an isolated non-test source before scheduling those months"
        )
    bounded = curated.filter(
        F.col("flight_date").between(F.lit(start.isoformat()).cast("date"), F.lit(end.isoformat()).cast("date"))
        & F.col("month").isin(month_numbers)
    )
    if "year" in curated.columns:
        bounded = bounded.filter(F.col("year").isin(years))
    return bounded


def _assert_unique_prediction_identity(source: DataFrame) -> None:
    """Require the upstream durable record ID; natural-key uniqueness is not assumed."""
    if "source_record_id" not in source.columns:
        raise ValueError(
            "curated input has no stable source_record_id; add a durable source-file/record locator upstream before prediction"
        )
    null_id = source.filter(F.col("source_record_id").isNull()).limit(1).count()
    if null_id:
        raise ValueError("source_record_id must be non-null for every prediction input row")
    repeated_id = source.groupBy("source_record_id").count().filter(F.col("count") > 1).limit(1).count()
    if repeated_id:
        raise ValueError("duplicate source_record_id values detected in the requested period")


def predict_curated_flights(
    model: PipelineModel,
    curated: DataFrame,
    manifest: dict,
    *,
    start_date: str,
    end_date: str,
    batch_id: str,
    model_version: str,
    prediction_timestamp: datetime | None = None,
) -> tuple[DataFrame, dict[str, int]]:
    """Score the approved non-test range using only manifest-bound settings."""
    validate_batch_range(start_date, end_date)
    validate_identifier(batch_id, "batch-id")
    threshold = validate_model_manifest(manifest, model_version)
    period = _bounded_source(curated, start_date, end_date)
    input_rows = period.count()
    _assert_unique_prediction_identity(period)

    prepared = prepare_ml_inference_data(period)
    valid_rows = prepared.count()
    rejected_rows = input_rows - valid_rows
    if valid_rows <= 0:
        raise ValueError("no valid pre-departure rows exist in the requested batch period")

    scored = model.transform(prepared)
    probability = vector_to_array("probability")[1].cast("double")
    timestamp = prediction_timestamp or datetime.now(timezone.utc)
    predictions = scored.select(
        F.col("source_record_id").cast("string").alias("source_record_id"),
        "flight_date",
        "scheduled_departure",
        "airline",
        "flight_number",
        "tail_number",
        "origin_airport",
        "destination_airport",
        F.when(probability >= F.lit(threshold), 1)
        .otherwise(0)
        .cast("int")
        .alias("predicted_is_delayed"),
        probability.alias("delay_probability"),
        F.lit(threshold).cast("double").alias("threshold"),
        F.lit(timestamp).cast("timestamp").alias("prediction_timestamp"),
        F.lit(batch_id).alias("batch_id"),
        F.lit(model_version).alias("model_version"),
        F.year("flight_date").cast("int").alias("flight_year"),
        F.month("flight_date").cast("int").alias("flight_month"),
    )
    if tuple(predictions.columns) != PREDICTION_COLUMNS:
        raise RuntimeError("internal prediction schema does not match the published contract")
    invalid_probability = predictions.filter(
        F.col("delay_probability").isNull()
        | (F.col("delay_probability") < 0.0)
        | (F.col("delay_probability") > 1.0)
    ).limit(1).count()
    if invalid_probability:
        raise ValueError("model produced a null or out-of-range probability")
    predictions = predictions.persist()
    prediction_rows = predictions.count()
    if prediction_rows != valid_rows:
        predictions.unpersist()
        raise RuntimeError("prediction count does not reconcile with valid predictor rows")
    return predictions, {
        "input_rows": input_rows,
        "valid_rows": valid_rows,
        "rejected_rows": rejected_rows,
        "prediction_rows": prediction_rows,
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model-path", required=True)
    parser.add_argument("--model-version", required=True)
    parser.add_argument("--batch-id", required=True)
    parser.add_argument("--start-date", required=True)
    parser.add_argument("--end-date", required=True)
    parser.add_argument("--input-path", default=DEFAULT_INPUT_PATH)
    parser.add_argument("--output-root", default=DEFAULT_OUTPUT_ROOT)
    parser.add_argument("--write-hdfs", action="store_true")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    # Reject unsafe ranges and missing write approval before Spark starts or
    # the curated path is opened.
    validate_batch_range(args.start_date, args.end_date)
    validate_identifier(args.batch_id, "batch-id")
    validate_identifier(args.model_version, "model-version")
    if args.model_version != MODEL_VERSION:
        raise ValueError(f"unsupported model version: {args.model_version}")
    if not args.write_hdfs:
        raise PermissionError("prediction execution requires separate HDFS write approval")
    if os.environ.get("HADOOP_USER_NAME") != "hadoop":
        raise PermissionError("prediction staging requires HADOOP_USER_NAME=hadoop")
    batch_destination(args.output_root, args.batch_id)

    spark = (
        SparkSession.builder.appName("FlightDelayBatchPrediction")
        .config("spark.cores.max", "1")
        .config("spark.executorEnv.HADOOP_USER_NAME", "hadoop")
        .config("spark.sql.catalogImplementation", "in-memory")
        .config("spark.sql.hive.metastore.jars", "builtin")
        .config("spark.sql.shuffle.partitions", "16")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        model, manifest, _ = load_model_bundle(spark, args.model_path, args.model_version)
        curated = spark.read.parquet(args.input_path)
        predictions, audit = predict_curated_flights(
            model,
            curated,
            manifest,
            start_date=args.start_date,
            end_date=args.end_date,
            batch_id=args.batch_id,
            model_version=args.model_version,
        )
        try:
            result = stage_prediction_batch_hdfs(
                predictions,
                spark,
                output_root=args.output_root,
                source_path=args.input_path,
                batch_id=args.batch_id,
                model_version=args.model_version,
                start_date=args.start_date,
                end_date=args.end_date,
                input_rows=audit["input_rows"],
                valid_rows=audit["valid_rows"],
                rejected_rows=audit["rejected_rows"],
                write_authorized=args.write_hdfs,
            )
            print("PREDICTION_BATCH_RESULT=" + json.dumps(result, sort_keys=True))
        finally:
            predictions.unpersist()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
