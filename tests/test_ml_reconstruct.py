"""Guard the selected-model reconstruction against report drift."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from jobs.ml.reconstruct_selected_tree import EXPECTED_PARAMETERS, reconstruction_spec


class ReconstructedTreeSpecTests(unittest.TestCase):
    def write_report(self, directory: str, *, tree_threshold: float = 0.45) -> str:
        tree = {
            "name": "decision_tree_balanced_d6",
            "parameters": EXPECTED_PARAMETERS,
            "validation_best_threshold": {
                "threshold": tree_threshold,
                "f1": 0.25367,
                "precision": 0.15979,
                "recall": 0.61494,
            },
            "validation_pr_auc": 0.15638,
        }
        logistic = {
            "name": "logistic_balanced_r0_01",
            "parameters": {},
            "validation_best_threshold": {
                "threshold": 0.5,
                "f1": 0.25035,
                "precision": 0.16213,
                "recall": 0.54909,
            },
            "validation_pr_auc": 0.16243,
        }
        payload = {
            "input_path": "hdfs://namenode:9000/flight-delay/processed/flights_partitioned/",
            "feature_count": 670,
            "split_periods": {
                "train": ["2015-01-01", "2015-08-31"],
                "validation": ["2015-09-01", "2015-10-31"],
                "test": ["2015-11-01", "2015-12-31"],
            },
            "split_counts": {
                "train": {"rows": 3_836_893, "delayed": 747_836, "not_delayed": 3_089_057},
                "validation": {"rows": 945_031, "delayed": 114_773, "not_delayed": 830_258},
                "test": {"rows": 932_084, "delayed": 160_889, "not_delayed": 771_195},
            },
            "candidates": [logistic, tree],
        }
        path = Path(directory) / "report.json"
        path.write_text(json.dumps(payload), encoding="utf-8")
        return str(path)

    def test_recovers_only_validation_selected_tree_and_frozen_threshold(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            spec = reconstruction_spec(self.write_report(directory))
        self.assertEqual(spec["candidate"]["name"], "decision_tree_balanced_d6")
        self.assertEqual(spec["candidate"]["parameters"], EXPECTED_PARAMETERS)
        self.assertEqual(spec["threshold"], 0.45)
        self.assertEqual(spec["train_counts"]["rows"], 3_836_893)

    def test_rejects_changed_threshold(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = self.write_report(directory, tree_threshold=0.5)
            with self.assertRaisesRegex(ValueError, "threshold is 0.5"):
                reconstruction_spec(path)


if __name__ == "__main__":
    unittest.main()
