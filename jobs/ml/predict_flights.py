#!/usr/bin/env python3
"""Apply a saved Spark MLlib pipeline to valid pre-departure flight rows."""

from __future__ import annotations

import argparse

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, SparkSession, functions as F

from jobs.ml.feature_pipeline import prepare_ml_inference_data
from jobs.ml.model_utils import load_pipeline_model, write_predictions_hdfs


DEFAULT_INPUT_PATH = (
    "hdfs://namenode:9000/flight-delay/processed/flights_partitioned/"
)
PREDICTION_OUTPUT_COLUMNS = (
    "flight_date",
    "airline",
    "origin_airport",
    "destination_airport",
    "scheduled_departure",
    "scheduled_hour",
    "scheduled_minute",
    "predicted_is_delayed",
    "delay_probability",
    "model_version",
)


def predict_curated_flights(
    model: PipelineModel,
    curated: DataFrame,
    threshold: float,
    model_version: str,
) -> DataFrame:
    """Predict valid predictor rows without requiring a known outcome label."""
    if not 0.0 <= threshold <= 1.0:
        raise ValueError("threshold must be between zero and one")
    if not model_version.strip():
        raise ValueError("model version must not be empty")

    prepared = prepare_ml_inference_data(curated)
    scored = model.transform(prepared)
    score = vector_to_array("probability")[1]
    return scored.select(
        "flight_date",
        "airline",
        "origin_airport",
        "destination_airport",
        "scheduled_departure",
        "scheduled_hour",
        "scheduled_minute",
        F.when(score >= F.lit(threshold), 1)
        .otherwise(0)
        .cast("int")
        .alias("predicted_is_delayed"),
        score.cast("double").alias("delay_probability"),
        F.lit(model_version).alias("model_version"),
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model-path", required=True)
    parser.add_argument("--model-version", required=True)
    parser.add_argument("--threshold", required=True, type=float)
    parser.add_argument("--input-path", default=DEFAULT_INPUT_PATH)
    parser.add_argument("--output-path")
    parser.add_argument(
        "--write-hdfs",
        action="store_true",
        help="authorize the fail-closed HDFS prediction writer after review",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = (
        SparkSession.builder.appName("FlightDelayInference")
        .config("spark.cores.max", "1")
        .config("spark.executorEnv.HADOOP_USER_NAME", "hadoop")
        .config("spark.sql.catalogImplementation", "in-memory")
        .config("spark.sql.hive.metastore.jars", "builtin")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        model = load_pipeline_model(args.model_path)
        curated = spark.read.parquet(args.input_path)
        predictions = predict_curated_flights(
            model,
            curated,
            args.threshold,
            args.model_version,
        )
        if args.output_path:
            write_predictions_hdfs(
                predictions,
                spark,
                args.output_path,
                write_authorized=args.write_hdfs,
            )
            print(f"PREDICTIONS_WRITTEN={args.output_path}")
        else:
            print(f"PREDICTION_SCHEMA={predictions.schema.simpleString()}")
            print(f"PREDICTION_ROWS={predictions.count()}")
            predictions.show(10, truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
