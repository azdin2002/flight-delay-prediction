#!/usr/bin/env python3
"""One-off: recompute aggregated feature importance from the persisted v1 model.

Read-only on the model. Writes exactly one staging Parquet path with
errorifexists; the live Hive table and the other ML tables are untouched.
"""

from __future__ import annotations

import json
import os

from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from jobs.ml.feature_pipeline import (
    CATEGORICAL_FEATURE_COLUMNS,
    NUMERIC_FEATURE_COLUMNS,
    feature_names_from_preprocessor,
)

MODEL = "hdfs://namenode:9000/flight-delay/models/arrival_delay_pipeline/v1"
TARGET = "hdfs://namenode:9000/flight-delay/analytics/staging/model_feature_importance_fix_20261127"
AGGREGATION = "sum(one-hot importances)"
FEATURES = (*CATEGORICAL_FEATURE_COLUMNS, *NUMERIC_FEATURE_COLUMNS)


def _spark(app: str) -> SparkSession:
    return (
        SparkSession.builder.appName(app)
        .config("spark.master", "spark://spark-master:7077")
        .config("spark.cores.max", "1")
        .config("spark.executorEnv.HADOOP_USER_NAME", "hadoop")
        .config("spark.sql.catalogImplementation", "in-memory")
        .config("spark.sql.warehouse.dir", "file:/tmp/flight-delay-importance-fix-warehouse")
        .config("spark.sql.shuffle.partitions", "16")
        .config("spark.local.dir", "/tmp/flight-delay-importance-fix-local")
        .getOrCreate()
    )


def main() -> None:
    spark = _spark("FlightDelayFixFeatureImportance")
    try:
        model = PipelineModel.load(MODEL)
        classifier = model.stages[-1]
        names = feature_names_from_preprocessor(PipelineModel(stages=model.stages[:-1]))
        values = [float(v) for v in classifier.featureImportances.toArray()]

        aggregate = {name: 0.0 for name in FEATURES}
        for name, value in zip(names, values):
            original = name.split("=", 1)[0] if "=" in name else name
            if original.endswith("__index"):
                original = original[: -len("__index")]
            if original in aggregate:
                aggregate[original] += float(value)

        schema = StructType(
            [
                StructField("aggregation", StringType(), True),
                StructField("feature", StringType(), True),
                StructField("importance", DoubleType(), True),
            ]
        )
        frame = spark.createDataFrame(
            [(AGGREGATION, feature, aggregate[feature]) for feature in FEATURES], schema
        )
        frame.write.mode("errorifexists").parquet(TARGET)
        print(
            "FIX_IMPORTANCE_WRITE="
            + json.dumps(
                {"path": TARGET, "rows": frame.count(), "sum": sum(aggregate.values())},
                sort_keys=True,
            ),
            flush=True,
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
