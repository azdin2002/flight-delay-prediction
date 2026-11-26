"""Fail-closed partitioned prediction storage with immutable batch promotion."""

from __future__ import annotations

import os
from datetime import datetime, timezone
from typing import Any
from urllib.parse import urlsplit

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

from jobs.ml.prediction_contract import validate_batch_range, validate_identifier


PARTITION_COLUMNS = ("model_version", "flight_year", "flight_month")
HIVE_PARTITION_COLUMNS = ("batch_id", "model_version", "flight_year", "flight_month")
PREDICTION_COLUMNS = (
    "source_record_id",
    "flight_date",
    "scheduled_departure",
    "airline",
    "flight_number",
    "tail_number",
    "origin_airport",
    "destination_airport",
    "predicted_is_delayed",
    "delay_probability",
    "threshold",
    "prediction_timestamp",
    "batch_id",
    "model_version",
    "flight_year",
    "flight_month",
)
PHYSICAL_PARQUET_COLUMNS = tuple(
    column for column in PREDICTION_COLUMNS if column not in HIVE_PARTITION_COLUMNS
)
MANIFEST_FILENAME = "_BATCH_MANIFEST.json"


def assert_no_overlapping_batches(
    *,
    model_version: str,
    start_date: str,
    end_date: str,
    existing_manifests: list[dict[str, Any]],
) -> None:
    """Reject date overlap with a previously promoted batch of this model."""
    start, end = validate_batch_range(start_date, end_date)
    for manifest in existing_manifests:
        if manifest.get("model_version") != model_version:
            continue
        period = manifest.get("period", {})
        previous_start, previous_end = validate_batch_range(
            period.get("start_date"), period.get("end_date")
        )
        if start <= previous_end and end >= previous_start:
            raise ValueError(
                "requested prediction period overlaps a promoted batch for the same model version"
            )


def batch_destination(output_root: str, batch_id: str) -> str:
    """Return the Hive-compatible batch partition directory."""
    validate_identifier(batch_id, "batch-id")
    parsed = urlsplit(output_root)
    if parsed.scheme != "hdfs" or not parsed.netloc or not parsed.path.startswith("/"):
        raise ValueError("prediction output root must be an absolute hdfs:// URI")
    if parsed.query or parsed.fragment or parsed.username or parsed.password or any(
        part == ".." for part in parsed.path.split("/")
    ) or any(character.isspace() for character in output_root):
        raise ValueError("prediction output root must not contain credentials or URI suffixes")
    return output_root.rstrip("/") + f"/batch_id={batch_id}"


def build_batch_manifest(
    *,
    source_path: str,
    model_version: str,
    batch_id: str,
    start_date: str,
    end_date: str,
    input_rows: int,
    valid_rows: int,
    rejected_rows: int,
    output_path: str,
    files: list[str],
) -> dict[str, Any]:
    """Construct auditable batch metadata from measured run counts."""
    validate_identifier(batch_id, "batch-id")
    validate_identifier(model_version, "model-version")
    if min(input_rows, valid_rows, rejected_rows) < 0:
        raise ValueError("batch counts must be nonnegative")
    if input_rows != valid_rows + rejected_rows:
        raise ValueError("batch input rows must equal valid plus rejected rows")
    if not files:
        raise ValueError("batch manifest requires a nonempty Parquet file inventory")
    partitions = set()
    for relative_path in files:
        components = relative_path.split("/")
        values = {}
        for component in components:
            if "=" in component:
                key, value = component.split("=", 1)
                if key in {"model_version", "flight_year", "flight_month"}:
                    values[key] = value
        if set(values) == {"model_version", "flight_year", "flight_month"}:
            partitions.add((values["model_version"], int(values["flight_year"]), int(values["flight_month"])))
    if not partitions:
        raise ValueError("batch manifest requires verified model/year/month partition values")
    return {
        "batch_manifest_schema_version": 1,
        "batch_id": batch_id,
        "model_version": model_version,
        "source_path": source_path,
        "period": {"start_date": start_date, "end_date": end_date},
        "counts": {
            "input_rows": input_rows,
            "valid_rows": valid_rows,
            "rejected_rows": rejected_rows,
            "written_rows": valid_rows,
        },
        "output_path": output_path,
        "partition_columns": list(HIVE_PARTITION_COLUMNS),
        "partitions": [
            {
                "batch_id": batch_id,
                "model_version": version,
                "flight_year": year,
                "flight_month": month,
            }
            for version, year, month in sorted(partitions)
        ],
        "physical_parquet_columns": list(PHYSICAL_PARQUET_COLUMNS),
        "files": sorted(files),
        "created_utc": datetime.now(timezone.utc).isoformat(),
    }


def validate_batch_manifest(
    manifest: dict[str, Any], *, output_root: str, batch_id: str, model_version: str
) -> None:
    """Validate identity, measured counts, safe dates, schema, and partitions."""
    required = {
        "batch_manifest_schema_version", "batch_id", "model_version", "source_path",
        "period", "counts", "output_path", "partition_columns", "partitions",
        "physical_parquet_columns", "files", "created_utc",
    }
    if not isinstance(manifest, dict) or set(manifest) != required:
        raise ValueError("batch manifest fields do not match schema version 1")
    if manifest["batch_manifest_schema_version"] != 1:
        raise ValueError("unsupported batch manifest schema")
    if manifest["batch_id"] != batch_id or manifest["model_version"] != model_version:
        raise ValueError("batch manifest identity does not match requested promotion")
    validate_identifier(batch_id, "batch-id")
    validate_identifier(model_version, "model-version")
    period = manifest["period"]
    if not isinstance(period, dict) or set(period) != {"start_date", "end_date"}:
        raise ValueError("batch manifest period is malformed")
    validate_batch_range(period["start_date"], period["end_date"])
    counts = manifest["counts"]
    if not isinstance(counts, dict) or set(counts) != {
        "input_rows", "valid_rows", "rejected_rows", "written_rows"
    }:
        raise ValueError("batch manifest counts are malformed")
    if any(isinstance(value, bool) or not isinstance(value, int) or value < 0 for value in counts.values()):
        raise ValueError("batch manifest counts must be nonnegative integers")
    if counts["input_rows"] != counts["valid_rows"] + counts["rejected_rows"] or counts["valid_rows"] != counts["written_rows"]:
        raise ValueError("batch manifest counts do not reconcile")
    expected = batch_destination(output_root, batch_id)
    if manifest["output_path"].rstrip("/") != expected:
        raise ValueError("batch manifest output path is not the requested immutable batch path")
    if manifest["partition_columns"] != list(HIVE_PARTITION_COLUMNS):
        raise ValueError("batch manifest partition schema is invalid")
    if manifest["physical_parquet_columns"] != list(PHYSICAL_PARQUET_COLUMNS):
        raise ValueError("batch manifest physical schema is invalid")
    if not isinstance(manifest["files"], list) or not manifest["files"] or any(
        not isinstance(item, str) or not item.endswith(".parquet") for item in manifest["files"]
    ):
        raise ValueError("batch manifest Parquet file inventory is invalid")
    if not isinstance(manifest["partitions"], list) or not manifest["partitions"]:
        raise ValueError("batch manifest contains no partitions")
    seen = set()
    for part in manifest["partitions"]:
        if not isinstance(part, dict) or set(part) != set(HIVE_PARTITION_COLUMNS):
            raise ValueError("batch manifest partition entry is malformed")
        if part["batch_id"] != batch_id or part["model_version"] != model_version:
            raise ValueError("batch manifest partition identity mismatch")
        if not isinstance(part["flight_year"], int) or not isinstance(part["flight_month"], int) or not 1 <= part["flight_month"] <= 12:
            raise ValueError("batch manifest year/month partition is invalid")
        key = (part["batch_id"], part["model_version"], part["flight_year"], part["flight_month"])
        if key in seen:
            raise ValueError("batch manifest contains repeated partition entries")
        seen.add(key)
    paths_partitions = set()
    for relative_path in manifest["files"]:
        values = {}
        for component in relative_path.split("/"):
            if "=" in component:
                key, value = component.split("=", 1)
                if key in {"model_version", "flight_year", "flight_month"}:
                    values[key] = value
        if set(values) != {"model_version", "flight_year", "flight_month"}:
            raise ValueError("batch manifest file path lacks partition values")
        paths_partitions.add(
            (batch_id, values["model_version"], int(values["flight_year"]), int(values["flight_month"]))
        )
    if paths_partitions != seen:
        raise ValueError("batch manifest partition records do not match the file inventory")


def _validate_prediction_rows(
    predictions: DataFrame,
    *,
    batch_id: str,
    model_version: str,
) -> int:
    from pyspark.sql import functions as F

    missing = sorted(set(PREDICTION_COLUMNS).difference(predictions.columns))
    if missing:
        raise ValueError(f"prediction data is missing required columns: {missing}")
    if tuple(predictions.columns) != PREDICTION_COLUMNS:
        raise ValueError("prediction columns or order differ from the published schema")
    row_count = predictions.count()
    if row_count <= 0:
        raise ValueError("refusing to publish an empty prediction batch")
    invalid = predictions.filter(
        F.col("source_record_id").isNull()
        | F.col("flight_date").isNull()
        | F.col("predicted_is_delayed").isNull()
        | F.col("delay_probability").isNull()
        | (F.col("delay_probability") < 0.0)
        | (F.col("delay_probability") > 1.0)
        | (F.col("threshold") != 0.45)
        | (F.col("model_version") != model_version)
        | (F.col("batch_id") != batch_id)
        | (F.col("flight_year") != F.year("flight_date"))
        | (F.col("flight_month") != F.month("flight_date"))
    ).limit(1).count()
    if invalid:
        raise ValueError("prediction rows violate null, probability, threshold, version, batch, or date-partition checks")
    duplicates = (
        predictions.groupBy("source_record_id").count().filter(F.col("count") > 1).limit(1).count()
    )
    if duplicates:
        raise ValueError("duplicate source_record_id values prevent batch publication")
    return row_count


def _read_promoted_batch_manifests(spark, output_root: str) -> list[dict[str, Any]]:
    """Read metadata only; malformed final batches block further publication."""
    from jobs.ml.model_utils import hdfs_path_exists, read_hdfs_json

    if not hdfs_path_exists(spark, output_root):
        return []
    root = spark._jvm.org.apache.hadoop.fs.Path(output_root)
    filesystem = root.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    manifests = []
    for status in filesystem.listStatus(root):
        if not status.isDirectory():
            continue
        name = status.getPath().getName()
        if not name.startswith("batch_id="):
            continue
        batch_id = name[len("batch_id=") :]
        validate_identifier(batch_id, "existing batch-id")
        manifest_path = status.getPath().toString().rstrip("/") + "/" + MANIFEST_FILENAME
        manifest = read_hdfs_json(spark, manifest_path)
        validate_batch_manifest(
            manifest,
            output_root=output_root,
            batch_id=batch_id,
            model_version=manifest.get("model_version", ""),
        )
        manifests.append(manifest)
    return manifests


def stage_prediction_batch_hdfs(
    predictions: DataFrame,
    spark,
    *,
    output_root: str,
    source_path: str,
    batch_id: str,
    model_version: str,
    start_date: str,
    end_date: str,
    input_rows: int,
    valid_rows: int,
    rejected_rows: int,
    write_authorized: bool = False,
) -> dict[str, Any]:
    """Write and validate one immutable Parquet batch in staging.

    Any failure leaves the unique staging directory for inspection. This
    function never deletes or replaces a target. Promotion is a separate
    approval and operation.
    """
    if write_authorized is not True:
        raise PermissionError("HDFS prediction batch write requires explicit authorization")
    from jobs.ml.model_utils import (
        hdfs_file_inventory,
        hdfs_path_exists,
        hdfs_sibling_staging_path,
        write_hdfs_json,
    )

    if os.environ.get("HADOOP_USER_NAME") != "hadoop":
        raise PermissionError("HDFS prediction batch write must use the existing hadoop identity")
    validate_identifier(batch_id, "batch-id")
    validate_identifier(model_version, "model-version")
    destination = batch_destination(output_root, batch_id)
    if hdfs_path_exists(spark, destination):
        raise FileExistsError(f"refusing to overwrite existing prediction batch: {destination}")
    assert_no_overlapping_batches(
        model_version=model_version,
        start_date=start_date,
        end_date=end_date,
        existing_manifests=_read_promoted_batch_manifests(spark, output_root),
    )
    measured_rows = _validate_prediction_rows(
        predictions, batch_id=batch_id, model_version=model_version
    )
    if measured_rows != valid_rows or input_rows != valid_rows + rejected_rows:
        raise ValueError("prediction row counts do not reconcile with the inference audit")

    staging = hdfs_sibling_staging_path(spark, destination)
    data = predictions.drop("batch_id")
    data.write.mode("errorifexists").partitionBy(*PARTITION_COLUMNS).parquet(staging)
    filesystem_path = spark._jvm.org.apache.hadoop.fs.Path(staging)
    filesystem = filesystem_path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    if not filesystem.exists(spark._jvm.org.apache.hadoop.fs.Path(staging, "_SUCCESS")):
        raise RuntimeError(f"staged prediction data has no _SUCCESS; staging retained at {staging}")
    files = hdfs_file_inventory(spark, staging)
    parquet_files = [path for path in files if path.endswith(".parquet")]
    if not parquet_files:
        raise RuntimeError(f"staged prediction batch contains no Parquet files; staging retained at {staging}")

    restored = spark.read.parquet(staging)
    if tuple(column for column in restored.columns if column not in PARTITION_COLUMNS) != PHYSICAL_PARQUET_COLUMNS:
        raise RuntimeError(f"staged Parquet schema mismatch; staging retained at {staging}")
    if restored.count() != valid_rows:
        raise RuntimeError(f"staged prediction row count mismatch; staging retained at {staging}")
    if not any(path.startswith(f"model_version={model_version}/") for path in parquet_files):
        raise RuntimeError(f"staged partition layout mismatch; staging retained at {staging}")

    manifest = build_batch_manifest(
        source_path=source_path,
        model_version=model_version,
        batch_id=batch_id,
        start_date=start_date,
        end_date=end_date,
        input_rows=input_rows,
        valid_rows=valid_rows,
        rejected_rows=rejected_rows,
        output_path=destination,
        files=parquet_files,
    )
    validate_batch_manifest(
        manifest, output_root=output_root, batch_id=batch_id, model_version=model_version
    )
    write_hdfs_json(spark, staging.rstrip("/") + "/" + MANIFEST_FILENAME, manifest)
    return {"staging_path": staging, "intended_output_path": destination, "manifest": manifest}


def promote_prediction_batch_hdfs(
    spark,
    *,
    staging_path: str,
    output_root: str,
    batch_id: str,
    model_version: str,
    promote_authorized: bool = False,
) -> dict[str, Any]:
    """Revalidate a staged batch and atomically rename it to its final path."""
    if promote_authorized is not True:
        raise PermissionError("prediction batch promotion requires explicit approval")
    from jobs.ml.model_utils import (
        hdfs_file_inventory,
        hdfs_path_exists,
        promote_hdfs_path,
        read_hdfs_json,
    )

    from pyspark.sql import functions as F
    if os.environ.get("HADOOP_USER_NAME") != "hadoop":
        raise PermissionError("prediction promotion must use the existing hadoop identity")
    validate_identifier(batch_id, "batch-id")
    validate_identifier(model_version, "model-version")
    destination = batch_destination(output_root, batch_id)
    if hdfs_path_exists(spark, destination):
        raise FileExistsError(f"refusing to replace existing prediction batch: {destination}")
    manifest_path = staging_path.rstrip("/") + "/" + MANIFEST_FILENAME
    manifest = read_hdfs_json(spark, manifest_path)
    validate_batch_manifest(
        manifest, output_root=output_root, batch_id=batch_id, model_version=model_version
    )
    assert_no_overlapping_batches(
        model_version=model_version,
        start_date=manifest["period"]["start_date"],
        end_date=manifest["period"]["end_date"],
        existing_manifests=_read_promoted_batch_manifests(spark, output_root),
    )
    root = spark._jvm.org.apache.hadoop.fs.Path(staging_path)
    filesystem = root.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    if not filesystem.exists(spark._jvm.org.apache.hadoop.fs.Path(staging_path, "_SUCCESS")):
        raise RuntimeError(f"staged prediction batch has no _SUCCESS: {staging_path}")
    actual_files = hdfs_file_inventory(spark, staging_path)
    actual_parquet = sorted(path for path in actual_files if path.endswith(".parquet"))
    if actual_parquet != sorted(manifest["files"]):
        raise RuntimeError("staged Parquet files differ from the batch manifest")
    restored = spark.read.parquet(staging_path).withColumn(
        "batch_id", F.lit(batch_id).cast("string")
    ).select(*PREDICTION_COLUMNS)
    if tuple(column for column in restored.columns if column not in PARTITION_COLUMNS) != PHYSICAL_PARQUET_COLUMNS:
        raise RuntimeError("staged Parquet schema differs from the batch manifest")
    row_count = _validate_prediction_rows(
        restored, batch_id=batch_id, model_version=model_version
    )
    if row_count != manifest["counts"]["written_rows"]:
        raise RuntimeError("staged Parquet row count differs from the batch manifest")
    promote_hdfs_path(spark, staging_path, destination)
    return {"output_path": destination, "manifest": manifest}
