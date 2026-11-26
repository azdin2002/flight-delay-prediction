"""Pure validation helpers shared by batch prediction, storage, and Hive."""

from __future__ import annotations

import re
from datetime import date
from typing import Any


RESERVED_TEST_START = date(2015, 11, 1)
RESERVED_TEST_END = date(2015, 12, 31)
MODEL_NAME = "arrival_delay_pipeline"
MODEL_VERSION = "reconstructed_v1_20261125"
_IDENTIFIER = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")


def parse_iso_date(value: str, field_name: str) -> date:
    """Parse exactly an ISO calendar date and reject normalized variants."""
    try:
        parsed = date.fromisoformat(value)
    except (TypeError, ValueError) as error:
        raise ValueError(f"{field_name} must be a valid YYYY-MM-DD date") from error
    if parsed.isoformat() != value:
        raise ValueError(f"{field_name} must use YYYY-MM-DD format")
    return parsed


def validate_batch_range(start_date: str, end_date: str) -> tuple[date, date]:
    """Validate an inclusive date range and reject overlap with reserved test."""
    start = parse_iso_date(start_date, "start-date")
    end = parse_iso_date(end_date, "end-date")
    if start > end:
        raise ValueError("start-date must be on or before end-date")
    if start <= RESERVED_TEST_END and end >= RESERVED_TEST_START:
        raise ValueError("prediction range overlaps the reserved November–December 2015 test period")
    return start, end


def validate_identifier(value: str, field_name: str) -> str:
    """Validate a path-safe batch or model version identifier."""
    if not isinstance(value, str) or not _IDENTIFIER.fullmatch(value) or ".." in value:
        raise ValueError(f"{field_name} must be a path-safe identifier (1–128 ASCII characters)")
    return value


def validate_model_manifest(manifest: dict[str, Any], expected_version: str) -> float:
    """Return the frozen threshold only when manifest identity is exact."""
    from jobs.ml.model_manifest import validate_manifest

    validate_manifest(manifest)
    validate_identifier(expected_version, "model-version")
    model = manifest["model"]
    if model["name"] != MODEL_NAME or model["version"] != expected_version:
        raise ValueError("model path/version does not match the validated manifest")
    threshold = model["threshold"]
    if threshold != 0.45:
        raise ValueError("the selected model manifest must preserve threshold 0.45")
    return float(threshold)


def candidate_flight_key_columns() -> tuple[str, ...]:
    """Return a diagnostic natural key; it is never assumed unique."""
    return (
        "flight_date",
        "airline",
        "flight_number",
        "tail_number",
        "origin_airport",
        "destination_airport",
        "scheduled_departure",
    )
