"""Shared split and class-weight helpers for Spark ML jobs."""

from __future__ import annotations

import os
import json
import uuid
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


def hdfs_sibling_staging_path(spark, destination: str) -> str:
    """Create a unique sibling staging directory without touching final data."""
    path = spark._jvm.org.apache.hadoop.fs.Path(destination)
    parent = path.getParent()
    filesystem = parent.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    staging_parent = spark._jvm.org.apache.hadoop.fs.Path(parent, "_staging")
    if not filesystem.mkdirs(staging_parent) and not filesystem.exists(staging_parent):
        raise RuntimeError(f"could not create HDFS staging parent: {staging_parent}")
    staging = spark._jvm.org.apache.hadoop.fs.Path(
        staging_parent, f"{path.getName()}-{uuid.uuid4().hex}"
    )
    if filesystem.exists(staging):
        raise FileExistsError(f"unique staging path unexpectedly exists: {staging}")
    return staging.toString()


def promote_hdfs_path(spark, staging_path: str, destination: str) -> None:
    """Atomically rename a validated same-filesystem staging path to its target."""
    staging = spark._jvm.org.apache.hadoop.fs.Path(staging_path)
    destination_path = spark._jvm.org.apache.hadoop.fs.Path(destination)
    filesystem = destination_path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    if hdfs_path_exists(spark, destination):
        raise FileExistsError(f"refusing to overwrite existing HDFS target: {destination}")
    if not filesystem.exists(staging):
        raise FileNotFoundError(f"HDFS staging path does not exist: {staging_path}")
    if not filesystem.rename(staging, destination_path):
        raise RuntimeError(f"atomic HDFS promotion failed; staging retained at {staging_path}")


def write_hdfs_json(spark, destination: str, value: dict) -> None:
    """Create a single immutable UTF-8 JSON file through Hadoop FileSystem."""
    path = spark._jvm.org.apache.hadoop.fs.Path(destination)
    filesystem = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    if filesystem.exists(path):
        raise FileExistsError(f"refusing to overwrite HDFS metadata: {destination}")
    payload = json.dumps(value, sort_keys=True, indent=2, allow_nan=False) + "\n"
    stream = spark._jvm.java.io.ByteArrayInputStream(
        spark._jvm.java.lang.String(payload).getBytes("UTF-8")
    )
    output = filesystem.create(path, False)
    try:
        spark._jvm.org.apache.hadoop.io.IOUtils.copyBytes(
            stream,
            output,
            spark.sparkContext._jsc.hadoopConfiguration(),
            True,
        )
    except Exception:
        output.close()
        raise


def read_hdfs_json(spark, source: str) -> dict:
    """Read and parse one HDFS JSON file through Spark's Hadoop configuration."""
    path = spark._jvm.org.apache.hadoop.fs.Path(source)
    filesystem = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    if not filesystem.exists(path) or not filesystem.getFileStatus(path).isFile():
        raise FileNotFoundError(f"HDFS metadata file does not exist: {source}")
    stream = filesystem.open(path)
    try:
        reader = spark._jvm.java.io.BufferedReader(
            spark._jvm.java.io.InputStreamReader(stream, "UTF-8")
        )
        lines = []
        line = reader.readLine()
        while line is not None:
            lines.append(str(line))
            line = reader.readLine()
        reader.close()
    except Exception:
        stream.close()
        raise
    value = json.loads("\n".join(lines))
    if not isinstance(value, dict):
        raise ValueError(f"HDFS metadata must contain a JSON object: {source}")
    return value


def hdfs_file_inventory(spark, root: str) -> list[str]:
    """Return sorted relative file paths beneath an HDFS artifact directory."""
    base = spark._jvm.org.apache.hadoop.fs.Path(root)
    filesystem = base.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    if not filesystem.exists(base):
        raise FileNotFoundError(f"HDFS artifact path does not exist: {root}")
    statuses = filesystem.listFiles(base, True)
    paths = []
    while statuses.hasNext():
        path = statuses.next().getPath().toString()
        paths.append(path[len(root.rstrip("/")) + 1 :])
    return sorted(paths)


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
