"""Fixture-driven tests for the pure-Python report adapter and manifest."""

import copy
import json
import unittest

from jobs.ml.model_manifest import (
    CANDIDATE_NAME,
    EXPECTED_PARAMETERS,
    build_manifest,
    manifest_json,
    normalize_reports,
    validate_manifest,
)


def _metric_rows(rows=10, threshold=0.45):
    return {
        "accuracy": 0.8,
        "precision": 0.75,
        "recall": 0.6,
        "f1": 0.6666666667,
        "roc_auc": 0.82,
        "pr_auc": 0.71,
        "confusion_matrix": {"tn": 6, "fp": 1, "fn": 1, "tp": 2},
        "rows": rows,
        "threshold": threshold,
    }


def _reports():
    validation = _metric_rows()
    validation["f1"] = 0.6
    training = {
        "status": "failed",
        "input_path": "hdfs://namenode:9000/curated/",
        "feature_count": 9,
        "split_periods": {
            "train": ["2015-01-01", "2015-08-31"],
            "validation": ["2015-09-01", "2015-10-31"],
            "test": ["2015-11-01", "2015-12-31"],
        },
        "split_counts": {
            "train": {"rows": 100, "delayed": 25, "not_delayed": 75},
            "validation": {"rows": 10, "delayed": 2, "not_delayed": 8},
            "test": {"rows": 10, "delayed": 2, "not_delayed": 8},
        },
        "candidates": [
            {
                "name": CANDIDATE_NAME,
                "class_weighted": True,
                "parameters": dict(EXPECTED_PARAMETERS),
                "training_rows": 100,
                "validation_best_threshold": validation,
                "threshold_grid": [copy.deepcopy(validation)],
                "validation_roc_auc": 0.82,
                "validation_pr_auc": 0.7,
            }
        ],
    }
    reconstruction = {
        "status": "reconstructed_model_evaluation_complete",
        "model_identity": "reconstructed exact-configuration refit; not the original fitted model",
        "original_model_and_driver": "unavailable; fitted tree was not preserved",
        "original_test_evaluation": "occurred once; its metrics were lost after serialization failed",
        "recovery_test_access": "second access to the November–December 2015 test set",
        "selection": {
            "candidate": CANDIDATE_NAME,
            "validation_selection_unchanged": True,
            "validation_threshold": 0.45,
            "validation_f1": 0.6,
            "threshold_tuned_on_test": False,
        },
        "configuration": {
            **EXPECTED_PARAMETERS,
            "training_period": ["2015-01-01", "2015-08-31"],
            "test_period": ["2015-11-01", "2015-12-31"],
            "training_rows": 100,
            "feature_count": 9,
            "weighting_strategy": "inverse frequency: N_train / (2 * class_count), no resampling",
            "preprocessing": "jobs.ml.feature_pipeline.build_feature_pipeline fitted on training rows only",
            "eligibility_and_projection": "ETL is_ml_eligible plus select_ml_training_data feature allowlist",
            "class_weights": {"0": 100 / 150, "1": 100 / 50},
        },
        "input_path": "hdfs://namenode:9000/curated/",
        "test_rows_scored": 10,
        "test_metrics": _metric_rows(),
        "writes": {"hdfs": False, "model": False, "predictions": False},
    }
    return training, reconstruction


def _normalize(training=None, reconstruction=None):
    actual_training, actual_reconstruction = _reports()
    return normalize_reports(
        training if training is not None else actual_training,
        reconstruction if reconstruction is not None else actual_reconstruction,
        training_report_reference="training_report.json",
        training_report_sha256="a" * 64,
        reconstructed_report_reference="reconstructed_evaluation.json",
        reconstructed_report_sha256="b" * 64,
    )


class ModelManifestTests(unittest.TestCase):
    def test_valid_report_combination_normalizes_and_builds_manifest(self):
        manifest = build_manifest(_normalize())
        self.assertEqual(manifest["model"]["status"], "reconstructed")
        self.assertEqual(manifest["model"]["parameters"], EXPECTED_PARAMETERS)
        self.assertEqual(manifest["validation_selection"]["threshold"], 0.45)
        self.assertEqual(manifest["training"]["available_split_counts"]["train"]["rows"], 100)
        self.assertNotIn("software_versions", manifest)

    def test_missing_report_fields_fail_clearly(self):
        training, reconstruction = _reports()
        del training["split_counts"]
        with self.assertRaisesRegex(ValueError, "split_counts"):
            _normalize(training, reconstruction)

    def test_conflicting_model_configurations_are_rejected(self):
        training, reconstruction = _reports()
        training["candidates"][0]["parameters"]["maxDepth"] = 5
        with self.assertRaisesRegex(ValueError, "parameters"):
            _normalize(training, reconstruction)

        training, reconstruction = _reports()
        reconstruction["configuration"]["seed"] = 9
        with self.assertRaisesRegex(ValueError, "seed"):
            _normalize(training, reconstruction)

    def test_incorrect_validation_threshold_is_rejected(self):
        training, reconstruction = _reports()
        reconstruction["selection"]["validation_threshold"] = 0.5
        with self.assertRaisesRegex(ValueError, "threshold"):
            _normalize(training, reconstruction)

    def test_incorrect_model_identity_is_rejected(self):
        training, reconstruction = _reports()
        reconstruction["selection"]["candidate"] = "logistic_balanced_r0_01"
        with self.assertRaisesRegex(ValueError, "different model candidate"):
            _normalize(training, reconstruction)

    def test_missing_test_metric_is_rejected(self):
        training, reconstruction = _reports()
        del reconstruction["test_metrics"]["roc_auc"]
        with self.assertRaisesRegex(ValueError, "roc_auc"):
            _normalize(training, reconstruction)

    def test_reconstructed_and_original_evaluations_remain_distinct(self):
        result = _normalize()
        evaluation = result["test_evaluation"]
        self.assertEqual(evaluation["evaluation_kind"], "reconstructed_model")
        self.assertEqual(evaluation["test_model_evaluation_number"], 2)
        self.assertIn("not the original", evaluation["metrics_belong_to"])
        self.assertIn("metrics were lost", evaluation["original_evaluation"])

    def test_optional_versions_are_not_fabricated_but_can_be_supplied(self):
        normalized = _normalize()
        self.assertNotIn("software_versions", normalized)
        manifest = build_manifest(
            normalized,
            software_versions={"spark": "4.2.1", "python": "3.10.12", "numpy": "1.26.4"},
        )
        self.assertEqual(manifest["software_versions"]["numpy"], "1.26.4")

    def test_manifest_serialization_is_deterministic_and_validated(self):
        manifest = build_manifest(_normalize())
        encoded = manifest_json(manifest)
        self.assertEqual(json.loads(encoded), manifest)
        self.assertEqual(encoded, manifest_json(manifest))

        malformed = copy.deepcopy(manifest)
        malformed["test_evaluation"]["metrics_belong_to"] = "original model"
        with self.assertRaisesRegex(ValueError, "incorrectly attributes"):
            validate_manifest(malformed)

        malformed = copy.deepcopy(manifest)
        malformed["features"]["names"].reverse()
        with self.assertRaisesRegex(ValueError, "feature names or order"):
            validate_manifest(malformed)

        malformed = copy.deepcopy(manifest)
        malformed["model"]["threshold"] = 0.5
        with self.assertRaisesRegex(ValueError, "identity or frozen configuration"):
            validate_manifest(malformed)


if __name__ == "__main__":
    unittest.main()
