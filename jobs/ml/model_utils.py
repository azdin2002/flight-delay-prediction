"""Shared split and class-weight helpers for Spark ML jobs."""

from __future__ import annotations

import os
from pathlib import Path

from pyspark.ml import PipelineModel
from pyspark.sql import DataFrame, functions as F


DATE_SPLITS = {
    "train": ("2015-01-01", "2015-08-31"),
    "validation": ("2015-09-01", "2015-10-31"),
    "test": ("2015-11-01", "2015-12-31"),
}
LABEL_COLUMN = "is_delayed"


def split_eligible_flights(curated: DataFrame) -> dict[str, DataFrame]:
    """Split eligible curated rows chronologically; dates are not predictors."""
    required = {"flight_date", "is_ml_eligible", LABEL_COLUMN}
    missing = sorted(required.difference(curated.columns))
    if missing:
        raise ValueError(f"curated data is missing split columns: {missing}")

    eligible = curated.filter(
        F.col("is_ml_eligible") & F.col("flight_date").isNotNull()
    )
    result = {}
    for name, (start, end) in DATE_SPLITS.items():
        result[name] = eligible.filter(
            F.col("flight_date").between(F.lit(start).cast("date"), F.lit(end).cast("date"))
        )
    return result


def collect_label_counts(data: DataFrame) -> dict[int, int]:
    """Collect the two small label counts, never the flight rows."""
    counts = {int(row[LABEL_COLUMN]): int(row["count"]) for row in
              data.groupBy(LABEL_COLUMN).count().collect() if row[LABEL_COLUMN] is not None}
    return {0: counts.get(0, 0), 1: counts.get(1, 0)}


def balanced_class_weights(counts: dict[int, int]) -> dict[int, float]:
    """Return inverse-frequency weights with equal total weight per class."""
    present = {label: count for label, count in counts.items() if count > 0}
    if set(present) != {0, 1}:
        raise ValueError("balanced weights require both target classes")
    total = sum(present.values())
    return {label: total / (2.0 * count) for label, count in present.items()}


def with_class_weights(
    data: DataFrame,
    weights: dict[int, float],
    output_column: str = "class_weight",
) -> DataFrame:
    """Add precomputed balanced class weights without resampling rows."""
    return data.withColumn(
        output_column,
        F.when(F.col(LABEL_COLUMN) == 1, F.lit(float(weights[1])))
        .when(F.col(LABEL_COLUMN) == 0, F.lit(float(weights[0])))
        .otherwise(F.lit(None).cast("double")),
    )


def save_pipeline_local(model: PipelineModel, destination: str) -> str:
    """Save a temporary local pipeline without resolving paths through HDFS."""
    path = Path(destination)
    if path.exists():
        raise FileExistsError(f"refusing to overwrite model path: {path}")
    model.write().save(path.as_uri())
    return path.as_uri()


def load_pipeline_model(destination: str) -> PipelineModel:
    """Load a PipelineModel from an HDFS URI or a local filesystem path."""
    if destination.startswith(("hdfs://", "file://")):
        uri = destination
    else:
        uri = Path(destination).as_uri()
    return PipelineModel.load(uri)


def hdfs_path_exists(spark, destination: str) -> bool:
    path = spark._jvm.org.apache.hadoop.fs.Path(destination)
    filesystem = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    return bool(filesystem.exists(path))


def save_pipeline_hdfs(
    model: PipelineModel,
    spark,
    destination: str,
    *,
    write_authorized: bool = False,
) -> None:
    """Fail-closed versioned HDFS model write; requires explicit authorization."""
    if write_authorized is not True:
        raise PermissionError("HDFS model write requires explicit authorization")
    if os.environ.get("HADOOP_USER_NAME") != "hadoop":
        raise PermissionError("HDFS model write must use the existing hadoop identity")
    if not destination.startswith("hdfs://"):
        raise ValueError("model destination must be an explicit hdfs:// URI")
    if hdfs_path_exists(spark, destination):
        raise FileExistsError(f"refusing to overwrite existing model: {destination}")
    model.write().save(destination)
    if not hdfs_path_exists(spark, destination):
        raise RuntimeError(f"model path was not created: {destination}")


def write_hdfs_json(spark, destination: str, value: dict, *, write_authorized: bool = False) -> int:
    """Create a small JSON object once through Hadoop's configured filesystem.

    Production callers must supply an HDFS URI and retain the existing hadoop
    identity check. A file URI is accepted only for isolated local-Spark tests.
    """
    import json

    if write_authorized is not True:
        raise PermissionError("HDFS metadata write requires explicit authorization")
    if not destination.startswith(("hdfs://", "file://")):
        raise ValueError("metadata destination must be an explicit hdfs:// or file:// URI")
    if destination.startswith("hdfs://") and os.environ.get("HADOOP_USER_NAME") != "hadoop":
        raise PermissionError("HDFS metadata write must use the existing hadoop identity")
    path = spark._jvm.org.apache.hadoop.fs.Path(destination)
    filesystem = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    if filesystem.exists(path):
        raise FileExistsError(f"refusing to overwrite HDFS metadata: {destination}")
    payload = json.dumps(value, sort_keys=True, indent=2, allow_nan=False) + "\n"
    encoded = payload.encode("utf-8")
    output = filesystem.create(path, False)
    try:
        # Py4J automatically converts bytearray to Java byte[]; avoid invoking
        # java.lang.String(), which Py4J maps back into a Python str.
        output.write(bytearray(encoded))
        output.hflush()
        output.close()
    except Exception:
        output.close()
        raise
    return len(encoded)


def hdfs_path_size(spark, destination: str) -> int:
    """Return logical bytes under a Hadoop filesystem path."""
    path = spark._jvm.org.apache.hadoop.fs.Path(destination)
    filesystem = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    if not filesystem.exists(path):
        raise FileNotFoundError(destination)
    return int(filesystem.getContentSummary(path).getLength())


def write_predictions_hdfs(
    predictions: DataFrame,
    spark,
    destination: str,
    *,
    write_authorized: bool = False,
) -> None:
    """Fail-closed Parquet prediction write that refuses existing destinations."""
    if write_authorized is not True:
        raise PermissionError("HDFS prediction write requires explicit authorization")
    if os.environ.get("HADOOP_USER_NAME") != "hadoop":
        raise PermissionError("HDFS prediction write must use the existing hadoop identity")
    if not destination.startswith("hdfs://"):
        raise ValueError("prediction destination must be an explicit hdfs:// URI")
    if hdfs_path_exists(spark, destination):
        raise FileExistsError(f"refusing to overwrite existing predictions: {destination}")
    predictions.write.mode("errorifexists").parquet(destination)
    if not hdfs_path_exists(spark, destination):
        raise RuntimeError(f"prediction path was not created: {destination}")
