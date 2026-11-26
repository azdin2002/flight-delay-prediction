"""Pure Hive DDL/partition-registration planning helpers (no Hive connection)."""

from __future__ import annotations

from typing import Any
from urllib.parse import urlsplit

from jobs.ml.prediction_contract import validate_identifier
from jobs.ml.prediction_storage import validate_batch_manifest


TABLE_NAME = "flight_delay.arrival_delay_predictions"
TABLE_LOCATION = "hdfs://namenode:9000/flight-delay/predictions/arrival_delay"


def registration_action(existing_location: str | None, expected_location: str) -> str:
    """Return add/skip, refusing a same-name partition at a different path."""
    if existing_location is None:
        return "add"
    if existing_location.rstrip("/") == expected_location.rstrip("/"):
        return "skip"
    raise ValueError(
        f"Hive partition already exists at {existing_location!r}, expected {expected_location!r}"
    )


def partition_registration_statements(
    batch_manifest: dict[str, Any],
    *,
    existing_partition_locations: dict[tuple[str, str, int, int], str] | None = None,
    table_name: str = TABLE_NAME,
    table_location: str = TABLE_LOCATION,
) -> list[dict[str, str]]:
    """Generate explicit additions only for partitions listed in the batch manifest."""
    if table_name != TABLE_NAME:
        raise ValueError(f"unexpected Hive target table: {table_name}")
    if table_location.rstrip("/") != TABLE_LOCATION:
        raise ValueError(f"unexpected Hive table location: {table_location}")
    if existing_partition_locations is None:
        raise ValueError(
            "read existing Hive partition locations first; registration planning must be idempotent and location-safe"
        )
    parsed = urlsplit(table_location)
    if parsed.scheme != "hdfs" or not parsed.netloc or parsed.query or parsed.fragment or parsed.username or parsed.password:
        raise ValueError("Hive table location must be an absolute HDFS URI")
    required = {"batch_manifest_schema_version", "batch_id", "model_version", "output_path", "partitions"}
    if not isinstance(batch_manifest, dict) or not required.issubset(batch_manifest):
        raise ValueError("validated batch manifest is missing registration fields")
    if batch_manifest["batch_manifest_schema_version"] != 1:
        raise ValueError("unsupported batch manifest schema")
    batch_id = validate_identifier(batch_manifest["batch_id"], "batch-id")
    version = validate_identifier(batch_manifest["model_version"], "model-version")
    validate_batch_manifest(
        batch_manifest,
        output_root=table_location,
        batch_id=batch_id,
        model_version=version,
    )
    expected_batch_root = table_location.rstrip("/") + f"/batch_id={batch_id}"
    if batch_manifest["output_path"].rstrip("/") != expected_batch_root:
        raise ValueError("batch output path is outside the configured Hive table location")
    partitions = batch_manifest["partitions"]
    if not isinstance(partitions, list) or not partitions:
        raise ValueError("batch manifest contains no explicit partitions")
    output = []
    seen = set()
    for partition in partitions:
        if not isinstance(partition, dict) or set(partition) != {
            "batch_id", "model_version", "flight_year", "flight_month"
        }:
            raise ValueError("batch manifest contains a malformed partition record")
        if partition["batch_id"] != batch_id or partition["model_version"] != version:
            raise ValueError("partition does not match its batch/model manifest identity")
        year, month = partition["flight_year"], partition["flight_month"]
        if isinstance(year, bool) or not isinstance(year, int) or not 1900 <= year <= 2200:
            raise ValueError("partition flight_year is invalid")
        if isinstance(month, bool) or not isinstance(month, int) or not 1 <= month <= 12:
            raise ValueError("partition flight_month is invalid")
        values = (batch_id, version, year, month)
        if values in seen:
            raise ValueError("batch manifest repeats a partition")
        seen.add(values)
        location = f"{expected_batch_root}/model_version={version}/flight_year={year}/flight_month={month}"
        action = registration_action(existing_partition_locations.get(values), location)
        if action == "skip":
            continue
        statement = (
            f"ALTER TABLE {TABLE_NAME} ADD PARTITION (batch_id='{batch_id}', "
            f"model_version='{version}', flight_year={year}, flight_month={month}) "
            f"LOCATION '{location}';"
        )
        output.append({"location": location, "partition": values, "statement": statement})
    return output
