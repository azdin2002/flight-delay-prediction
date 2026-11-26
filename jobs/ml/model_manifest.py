"""Strict adapter and manifest contract for the reconstructed flight model.

This module only reads local JSON evidence and builds in-memory metadata. It
does not import Spark, fit a model, access flight data, or persist artifacts.
"""

from __future__ import annotations

import hashlib
import json
import math
from pathlib import Path
from typing import Any


MANIFEST_SCHEMA_VERSION = 1
MODEL_NAME = "arrival_delay_pipeline"
MODEL_VERSION = "reconstructed_v1_20261125"
SOURCE_CODE_COMMIT = "c20eca670cca26fbbc4ee480757e364ef158873d"
CANDIDATE_NAME = "decision_tree_balanced_d6"
EXPECTED_PARAMETERS = {
    "featuresCol": "features",
    "labelCol": "is_delayed",
    "maxBins": 32,
    "maxDepth": 6,
    "minInstancesPerNode": 100,
    "seed": 20261124,
    "weightCol": "class_weight",
}
EXPECTED_PERIODS = {
    "training": ["2015-01-01", "2015-08-31"],
    "validation": ["2015-09-01", "2015-10-31"],
    "test": ["2015-11-01", "2015-12-31"],
}
FEATURE_NAMES = [
    "airline",
    "origin_airport",
    "destination_airport",
    "month",
    "day",
    "day_of_week",
    "scheduled_hour",
    "scheduled_minute",
    "distance",
]
EXPECTED_METRIC_KEYS = {
    "accuracy",
    "precision",
    "recall",
    "f1",
    "roc_auc",
    "pr_auc",
    "confusion_matrix",
    "rows",
    "threshold",
}
EXPECTED_CONFUSION_KEYS = {"tn", "fp", "fn", "tp"}


def _required(mapping: dict[str, Any], key: str, context: str) -> Any:
    if key not in mapping or mapping[key] is None:
        raise ValueError(f"{context} is missing required field: {key}")
    return mapping[key]


def _period(value: Any, expected: list[str], context: str) -> list[str]:
    if value != expected:
        raise ValueError(f"{context} period {value!r} does not match {expected!r}")
    return list(expected)


def _number(value: Any, context: str, *, low: float, high: float) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{context} must be numeric")
    result = float(value)
    if not math.isfinite(result) or not low <= result <= high:
        raise ValueError(f"{context} is outside the allowed range [{low}, {high}]")
    return result


def _validate_metrics(metrics: Any, context: str, threshold: float) -> dict[str, Any]:
    if not isinstance(metrics, dict):
        raise ValueError(f"{context} must be an object")
    missing = EXPECTED_METRIC_KEYS.difference(metrics)
    if missing:
        raise ValueError(f"{context} is missing required metrics: {sorted(missing)}")
    confusion = metrics["confusion_matrix"]
    if not isinstance(confusion, dict) or set(confusion) != EXPECTED_CONFUSION_KEYS:
        raise ValueError(f"{context}.confusion_matrix must contain TN, FP, FN, and TP")
    checked_confusion = {}
    for key in sorted(EXPECTED_CONFUSION_KEYS):
        value = confusion[key]
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise ValueError(f"{context}.confusion_matrix.{key} must be a nonnegative integer")
        checked_confusion[key] = value
    rows = metrics["rows"]
    if isinstance(rows, bool) or not isinstance(rows, int) or rows <= 0:
        raise ValueError(f"{context}.rows must be a positive integer")
    if sum(checked_confusion.values()) != rows:
        raise ValueError(f"{context} confusion matrix does not sum to its row count")
    actual_threshold = _number(metrics["threshold"], f"{context}.threshold", low=0, high=1)
    if actual_threshold != threshold:
        raise ValueError(f"{context} threshold {actual_threshold} does not match {threshold}")
    result = {
        key: _number(metrics[key], f"{context}.{key}", low=0, high=1)
        for key in ("accuracy", "precision", "recall", "f1", "roc_auc", "pr_auc")
    }
    result.update(
        {
            "confusion_matrix": checked_confusion,
            "rows": rows,
            "threshold": actual_threshold,
        }
    )
    return result


def _rank_validation_candidate(candidate: dict[str, Any]) -> tuple[float, float, float, float]:
    metrics = _required(candidate, "validation_best_threshold", candidate.get("name", "candidate"))
    return (
        float(_required(metrics, "f1", "validation_best_threshold")),
        float(_required(candidate, "validation_pr_auc", candidate.get("name", "candidate"))),
        float(_required(metrics, "recall", "validation_best_threshold")),
        float(_required(metrics, "precision", "validation_best_threshold")),
    )


def normalize_reports(
    training_report: dict[str, Any],
    reconstructed_report: dict[str, Any],
    *,
    training_report_reference: str,
    training_report_sha256: str,
    reconstructed_report_reference: str,
    reconstructed_report_sha256: str,
    source_code_commit: str = SOURCE_CODE_COMMIT,
) -> dict[str, Any]:
    """Validate and normalize the two preserved evidence reports.

    Optional runtime versions are intentionally not inferred from the adapter
    host. They may be added later from the actual model-building runtime.
    """
    if not isinstance(training_report, dict) or not isinstance(reconstructed_report, dict):
        raise ValueError("both reports must contain top-level JSON objects")

    split_periods = _required(training_report, "split_periods", "training report")
    if not isinstance(split_periods, dict):
        raise ValueError("training report split_periods must be an object")
    report_period_keys = {"training": "train", "validation": "validation", "test": "test"}
    for name, report_key in report_period_keys.items():
        _period(
            _required(split_periods, report_key, "training report split_periods"),
            EXPECTED_PERIODS[name],
            name,
        )

    split_counts = _required(training_report, "split_counts", "training report")
    if not isinstance(split_counts, dict):
        raise ValueError("training report split_counts must be an object")
    for split in ("train", "validation", "test"):
        counts = _required(split_counts, split, "training report split_counts")
        if not isinstance(counts, dict):
            raise ValueError(f"split_counts.{split} must be an object")
        values = {key: _required(counts, key, f"split_counts.{split}") for key in ("rows", "delayed", "not_delayed")}
        if any(isinstance(value, bool) or not isinstance(value, int) or value < 0 for value in values.values()):
            raise ValueError(f"split_counts.{split} values must be nonnegative integers")
        if values["rows"] != values["delayed"] + values["not_delayed"]:
            raise ValueError(f"split_counts.{split} class counts do not sum to rows")

    candidates = _required(training_report, "candidates", "training report")
    if not isinstance(candidates, list) or not candidates:
        raise ValueError("training report candidates must be a nonempty list")
    candidate_names = [item.get("name") for item in candidates if isinstance(item, dict)]
    if len(candidate_names) != len(candidates) or len(candidate_names) != len(set(candidate_names)):
        raise ValueError("training report candidates must have unique names")
    matches = [item for item in candidates if item["name"] == CANDIDATE_NAME]
    if len(matches) != 1:
        raise ValueError(f"training report must contain exactly one {CANDIDATE_NAME} candidate")
    selected = matches[0]
    if _required(selected, "parameters", CANDIDATE_NAME) != EXPECTED_PARAMETERS:
        raise ValueError("training report Decision Tree parameters contradict the manifest contract")
    if _required(selected, "class_weighted", CANDIDATE_NAME) is not True:
        raise ValueError("training report selected Decision Tree is not class weighted")
    if max(candidates, key=_rank_validation_candidate) is not selected:
        raise ValueError("training report validation ranking does not select the Decision Tree")

    validation_result = _required(selected, "validation_best_threshold", CANDIDATE_NAME)
    validation_metrics = {
        **validation_result,
        "roc_auc": _required(selected, "validation_roc_auc", CANDIDATE_NAME),
        "pr_auc": _required(selected, "validation_pr_auc", CANDIDATE_NAME),
    }
    selected_threshold = _number(
        _required(validation_result, "threshold", f"{CANDIDATE_NAME}.validation_best_threshold"),
        "validation-selected threshold",
        low=0,
        high=1,
    )
    if selected_threshold != 0.45:
        raise ValueError(f"validation-selected threshold is {selected_threshold}, expected 0.45")
    threshold_grid = _required(selected, "threshold_grid", CANDIDATE_NAME)
    grid_matches = [item for item in threshold_grid if item.get("threshold") == selected_threshold]
    if len(grid_matches) != 1 or grid_matches[0] != validation_result:
        raise ValueError("validation threshold evidence is missing or conflicts with its threshold grid")

    reconstruction_selection = _required(reconstructed_report, "selection", "reconstructed report")
    if not isinstance(reconstruction_selection, dict):
        raise ValueError("reconstructed report selection must be an object")
    if _required(reconstruction_selection, "candidate", "reconstructed report selection") != CANDIDATE_NAME:
        raise ValueError("reconstructed report identifies a different model candidate")
    if reconstruction_selection.get("validation_selection_unchanged") is not True:
        raise ValueError("reconstructed report does not confirm unchanged validation selection")
    if reconstruction_selection.get("threshold_tuned_on_test") is not False:
        raise ValueError("reconstructed report does not confirm threshold was not tuned on test")
    if _number(_required(reconstruction_selection, "validation_threshold", "reconstructed selection"), "reconstructed validation threshold", low=0, high=1) != selected_threshold:
        raise ValueError("reconstructed threshold conflicts with original validation selection")
    if not math.isclose(float(_required(reconstruction_selection, "validation_f1", "reconstructed selection")), float(validation_result["f1"]), rel_tol=0, abs_tol=1e-12):
        raise ValueError("reconstructed validation F1 conflicts with original selection evidence")

    configuration = _required(reconstructed_report, "configuration", "reconstructed report")
    if not isinstance(configuration, dict):
        raise ValueError("reconstructed report configuration must be an object")
    for key, expected in EXPECTED_PARAMETERS.items():
        if _required(configuration, key, "reconstructed report configuration") != expected:
            raise ValueError(f"reconstructed configuration {key} conflicts with selected candidate")
    _period(_required(configuration, "training_period", "reconstructed configuration"), EXPECTED_PERIODS["training"], "reconstructed training")
    _period(_required(configuration, "test_period", "reconstructed configuration"), EXPECTED_PERIODS["test"], "reconstructed test")
    if int(_required(configuration, "training_rows", "reconstructed configuration")) != split_counts["train"]["rows"]:
        raise ValueError("reconstructed training row count conflicts with the original report")
    if _required(configuration, "weighting_strategy", "reconstructed configuration") != "inverse frequency: N_train / (2 * class_count), no resampling":
        raise ValueError("reconstructed report has an unsupported class-weighting strategy")
    if _required(configuration, "preprocessing", "reconstructed configuration") != "jobs.ml.feature_pipeline.build_feature_pipeline fitted on training rows only":
        raise ValueError("reconstructed report preprocessing does not match the training-only feature pipeline")
    if _required(configuration, "eligibility_and_projection", "reconstructed configuration") != "ETL is_ml_eligible plus select_ml_training_data feature allowlist":
        raise ValueError("reconstructed report eligibility/projection conflicts with the ETL contract")

    expected_weights = {
        "0": split_counts["train"]["rows"] / (2 * split_counts["train"]["not_delayed"]),
        "1": split_counts["train"]["rows"] / (2 * split_counts["train"]["delayed"]),
    }
    observed_weights = _required(configuration, "class_weights", "reconstructed configuration")
    if not isinstance(observed_weights, dict) or set(observed_weights) != {"0", "1"}:
        raise ValueError("reconstructed class_weights must contain labels 0 and 1")
    if any(not math.isclose(float(observed_weights[key]), value, rel_tol=1e-12) for key, value in expected_weights.items()):
        raise ValueError("reconstructed class weights conflict with original training class counts")

    if _required(reconstructed_report, "status", "reconstructed report") != "reconstructed_model_evaluation_complete":
        raise ValueError("reconstructed report is not marked as a completed reconstructed-model evaluation")
    if "reconstructed" not in str(_required(reconstructed_report, "model_identity", "reconstructed report")).lower():
        raise ValueError("reconstructed report does not identify a reconstructed model")
    if "unavailable" not in str(_required(reconstructed_report, "original_model_and_driver", "reconstructed report")).lower():
        raise ValueError("reconstructed report does not record that the original fitted model was unavailable")
    if "lost" not in str(_required(reconstructed_report, "original_test_evaluation", "reconstructed report")).lower():
        raise ValueError("reconstructed report does not distinguish the lost original evaluation metrics")
    if "second" not in str(_required(reconstructed_report, "recovery_test_access", "reconstructed report")).lower():
        raise ValueError("reconstructed report does not identify the second model evaluation")
    writes = _required(reconstructed_report, "writes", "reconstructed report")
    if not isinstance(writes, dict) or any(writes.get(key) is not False for key in ("hdfs", "model", "predictions")):
        raise ValueError("reconstructed report must confirm no HDFS, model, or prediction writes")

    metrics = _validate_metrics(
        _required(reconstructed_report, "test_metrics", "reconstructed report"),
        "reconstructed test metrics",
        selected_threshold,
    )
    if metrics["rows"] != split_counts["test"]["rows"] or metrics["rows"] != _required(reconstructed_report, "test_rows_scored", "reconstructed report"):
        raise ValueError("reconstructed test metric row count conflicts with preserved split counts")

    feature_count = _required(training_report, "feature_count", "training report")
    if isinstance(feature_count, bool) or not isinstance(feature_count, int) or feature_count <= 0:
        raise ValueError("training report feature_count must be a positive integer")
    if _required(configuration, "feature_count", "reconstructed configuration") != feature_count:
        raise ValueError("reconstructed feature count conflicts with original training report")
    input_path = _required(training_report, "input_path", "training report")
    if _required(reconstructed_report, "input_path", "reconstructed report") != input_path:
        raise ValueError("reports refer to different curated input paths")
    if not source_code_commit:
        raise ValueError("source_code_commit is required")
    for value, label in (
        (training_report_sha256, "training report SHA-256"),
        (reconstructed_report_sha256, "reconstructed report SHA-256"),
    ):
        if len(value) != 64 or any(character not in "0123456789abcdef" for character in value.lower()):
            raise ValueError(f"{label} must be a 64-character hexadecimal digest")

    return {
        "model": {
            "name": MODEL_NAME,
            "version": MODEL_VERSION,
            "status": "reconstructed",
            "algorithm": "balanced Decision Tree",
            "candidate": CANDIDATE_NAME,
            "parameters": dict(EXPECTED_PARAMETERS),
            "threshold": selected_threshold,
        },
        "periods": {name: list(value) for name, value in EXPECTED_PERIODS.items()},
        "features": {
            "names": list(FEATURE_NAMES),
            "assembled_vector_size": feature_count,
        },
        "eligibility_and_leakage_prevention": {
            "eligibility": "ETL is_ml_eligible; excludes rows without a valid supervised label or valid predictors, including cancelled and diverted flights.",
            "projection": "ETL select_ml_training_data allowlist; only the ordered pre-departure feature columns are projected for fitting.",
            "preprocessing": "jobs.ml.feature_pipeline.build_feature_pipeline; categorical indexers/encoder and numeric scaler fitted on training rows only.",
            "leakage_prevention": "flight_date is used only for chronological splitting; outcome, cancellation/diversion, actual-time, taxi, and delay-cause fields are excluded from predictors.",
        },
        "training": {
            "input_path": input_path,
            "rows": split_counts["train"]["rows"],
            "class_counts": {
                "delayed": split_counts["train"]["delayed"],
                "not_delayed": split_counts["train"]["not_delayed"],
            },
            "class_weights": {key: float(observed_weights[key]) for key in ("0", "1")},
            "weighting_strategy": configuration["weighting_strategy"],
            "available_split_counts": {
                split: dict(split_counts[split]) for split in ("train", "validation", "test")
            },
        },
        "validation_selection": {
            "selected_candidate": CANDIDATE_NAME,
            "selected_by": "highest validation F1, then PR-AUC, recall, and precision",
            "threshold": selected_threshold,
            "metrics_at_threshold": _validate_metrics(validation_metrics, "validation selection metrics", selected_threshold),
            "original_selection_unchanged": True,
        },
        "test_evaluation": {
            "evaluation_kind": "reconstructed_model",
            "model_identity": str(reconstructed_report["model_identity"]),
            "original_evaluation": "The original model was evaluated on the test set, but its metrics were lost; the original fitted model and driver were unavailable.",
            "test_model_evaluation_number": 2,
            "metrics_belong_to": "reconstructed model only; not the original fitted model",
            "period": list(EXPECTED_PERIODS["test"]),
            "metrics": metrics,
        },
        "source_reports": [
            {"role": "original_training_and_validation_selection", "reference": training_report_reference, "sha256": training_report_sha256.lower()},
            {"role": "reconstructed_model_test_evaluation", "reference": reconstructed_report_reference, "sha256": reconstructed_report_sha256.lower()},
        ],
        "source_code_commit": source_code_commit,
    }


def adapt_report_files(
    training_report_path: str | Path,
    reconstructed_report_path: str | Path,
    *,
    source_code_commit: str = SOURCE_CODE_COMMIT,
) -> dict[str, Any]:
    """Read and hash local reports, then return their validated normalized form."""
    paths = (Path(training_report_path), Path(reconstructed_report_path))
    reports = []
    digests = []
    for path in paths:
        data = path.read_bytes()
        try:
            report = json.loads(data)
        except (UnicodeDecodeError, json.JSONDecodeError) as error:
            raise ValueError(f"invalid JSON report {path}: {error}") from error
        if not isinstance(report, dict):
            raise ValueError(f"report {path} must contain a top-level JSON object")
        reports.append(report)
        digests.append(hashlib.sha256(data).hexdigest())
    return normalize_reports(
        reports[0],
        reports[1],
        training_report_reference=str(paths[0]),
        training_report_sha256=digests[0],
        reconstructed_report_reference=str(paths[1]),
        reconstructed_report_sha256=digests[1],
        source_code_commit=source_code_commit,
    )


def build_manifest(
    normalized: dict[str, Any],
    *,
    software_versions: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Wrap normalized evidence in the versioned, strictly checked manifest."""
    manifest = {
        "manifest_schema_version": MANIFEST_SCHEMA_VERSION,
        **normalized,
    }
    if software_versions:
        allowed = {"spark", "python", "numpy"}
        if set(software_versions).difference(allowed) or any(
            not isinstance(value, str) or not value.strip()
            for value in software_versions.values()
        ):
            raise ValueError("software_versions may contain nonempty spark, python, and numpy strings only")
        manifest["software_versions"] = dict(software_versions)
    validate_manifest(manifest)
    return manifest


def validate_manifest(manifest: dict[str, Any]) -> None:
    """Reject unknown/missing contract fields and malformed manifest values."""
    expected_keys = {
        "manifest_schema_version", "model", "periods", "features",
        "eligibility_and_leakage_prevention", "training", "validation_selection",
        "test_evaluation", "source_reports", "source_code_commit",
    }
    allowed_keys = expected_keys | {"software_versions", "created_utc", "artifact"}
    if not isinstance(manifest, dict) or set(manifest).difference(allowed_keys):
        raise ValueError("manifest contains unknown top-level fields")
    missing = expected_keys.difference(manifest)
    if missing:
        raise ValueError(f"manifest is missing required fields: {sorted(missing)}")
    if manifest["manifest_schema_version"] != MANIFEST_SCHEMA_VERSION:
        raise ValueError("unsupported manifest_schema_version")
    model = manifest["model"]
    if not isinstance(model, dict) or model != {
        "name": MODEL_NAME,
        "version": MODEL_VERSION,
        "status": "reconstructed",
        "algorithm": "balanced Decision Tree",
        "candidate": CANDIDATE_NAME,
        "parameters": EXPECTED_PARAMETERS,
        "threshold": 0.45,
    }:
        raise ValueError("manifest model identity or frozen configuration is invalid")
    if manifest["periods"] != EXPECTED_PERIODS:
        raise ValueError("manifest chronological periods are invalid")
    if not isinstance(manifest["features"], dict) or manifest["features"].get("names") != FEATURE_NAMES:
        raise ValueError("manifest feature names or order are invalid")
    if not isinstance(manifest["features"].get("assembled_vector_size"), int) or manifest["features"]["assembled_vector_size"] <= 0:
        raise ValueError("manifest assembled vector size must be a positive integer")
    for section in ("eligibility_and_leakage_prevention", "training", "validation_selection", "test_evaluation"):
        if not isinstance(manifest[section], dict):
            raise ValueError(f"manifest {section} must be an object")
    training = manifest["training"]
    if not isinstance(training.get("rows"), int) or training["rows"] <= 0:
        raise ValueError("manifest training rows must be a positive integer")
    if set(training.get("class_counts", {})) != {"delayed", "not_delayed"}:
        raise ValueError("manifest training class counts are invalid")
    validation = manifest["validation_selection"]
    if validation.get("threshold") != 0.45 or validation.get("original_selection_unchanged") is not True:
        raise ValueError("manifest validation selection is invalid")
    _validate_metrics(validation.get("metrics_at_threshold"), "manifest validation metrics", 0.45)
    evaluation = manifest["test_evaluation"]
    if evaluation.get("evaluation_kind") != "reconstructed_model" or evaluation.get("test_model_evaluation_number") != 2:
        raise ValueError("manifest must label the second evaluation as reconstructed-model evaluation")
    if evaluation.get("metrics_belong_to") != "reconstructed model only; not the original fitted model":
        raise ValueError("manifest incorrectly attributes reconstructed-model metrics")
    _validate_metrics(evaluation.get("metrics"), "manifest test metrics", 0.45)
    if not isinstance(manifest["source_reports"], list) or len(manifest["source_reports"]) != 2:
        raise ValueError("manifest must identify both source reports")
    for report_ref in manifest["source_reports"]:
        if not isinstance(report_ref, dict) or set(report_ref) != {"role", "reference", "sha256"}:
            raise ValueError("manifest source report reference is malformed")
        digest = report_ref["sha256"]
        if not isinstance(digest, str) or len(digest) != 64 or any(c not in "0123456789abcdef" for c in digest):
            raise ValueError("manifest source report hash is invalid")
    if not isinstance(manifest["source_code_commit"], str) or not manifest["source_code_commit"]:
        raise ValueError("manifest source_code_commit is required")
    versions = manifest.get("software_versions", {})
    if not isinstance(versions, dict) or set(versions).difference({"spark", "python", "numpy"}):
        raise ValueError("manifest software_versions is malformed")
    if any(not isinstance(value, str) or not value.strip() for value in versions.values()):
        raise ValueError("manifest software_versions values must be nonempty strings")
    if "created_utc" in manifest:
        from datetime import datetime

        try:
            created = datetime.fromisoformat(manifest["created_utc"].replace("Z", "+00:00"))
        except (AttributeError, ValueError) as error:
            raise ValueError("manifest created_utc must be an ISO-8601 timestamp") from error
        if created.tzinfo is None:
            raise ValueError("manifest created_utc must include a timezone")
    if "artifact" in manifest:
        artifact = manifest["artifact"]
        artifact_keys = {
            "model_relative_path", "files", "validation_sample_rows",
            "reloaded_probabilities_match",
        }
        if not isinstance(artifact, dict) or set(artifact) != artifact_keys:
            raise ValueError("manifest artifact metadata is malformed")
        if artifact["model_relative_path"] != "model":
            raise ValueError("manifest model artifact path must be relative path 'model'")
        if not isinstance(artifact["files"], list) or not artifact["files"] or any(
            not isinstance(item, str) or not item for item in artifact["files"]
        ):
            raise ValueError("manifest artifact file inventory is invalid")
        if not isinstance(artifact["validation_sample_rows"], int) or artifact["validation_sample_rows"] <= 0:
            raise ValueError("manifest artifact validation sample size is invalid")
        if artifact["reloaded_probabilities_match"] is not True:
            raise ValueError("manifest artifact reload validation has not passed")


def manifest_json(manifest: dict[str, Any]) -> str:
    """Serialize only a valid manifest to deterministic JSON text."""
    validate_manifest(manifest)
    return json.dumps(manifest, sort_keys=True, indent=2, allow_nan=False) + "\n"
