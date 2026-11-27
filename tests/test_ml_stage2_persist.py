"""Stage 2 artifact table design checks in isolated local Spark."""
import json
import tempfile
import unittest
from pathlib import Path

from pyspark.sql import SparkSession

from jobs.ml.stage2_persist import _table_rows


class Stage2ArtifactTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.warehouse = tempfile.TemporaryDirectory(prefix="flight-delay-stage2-warehouse-")
        cls.spark = (SparkSession.builder.master("local[2]")
                     .appName("Stage2ArtifactLocalTests")
                     .config("spark.ui.enabled", "false")
                     .config("spark.sql.catalogImplementation", "in-memory")
                     .config("spark.sql.warehouse.dir", cls.warehouse.name)
                     .config("spark.sql.shuffle.partitions", "2")
                     .getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        cls.warehouse.cleanup()

    def test_metrics_tables_include_selected_model_and_test_baseline(self):
        report = {
            "split_counts": {"validation": {"rows": 50},
                             "test": {"rows": 100, "not_delayed": 80, "delayed": 20}},
            "candidates": [{
                "name": "decision_tree_balanced_d6",
                "parameters": {"maxDepth": 6, "seed": 7},
                "training_rows": 100,
                "validation_roc_auc": 0.6,
                "validation_pr_auc": 0.3,
                "validation_best_threshold": {
                    "threshold": 0.45, "precision": 0.2, "recall": 0.5,
                    "f1": 0.2857142857,
                    "confusion_matrix": {"tn": 30, "fp": 10, "fn": 5, "tp": 5},
                },
            }],
        }
        with tempfile.TemporaryDirectory(prefix="flight-delay-stage2-report-") as directory:
            report_path = Path(directory) / "report.json"
            report_path.write_text(json.dumps(report), encoding="utf-8")
            metrics = {"rows": 100, "roc_auc": 0.58, "pr_auc": 0.22,
                       "precision": 0.2, "recall": 0.5, "f1": 0.2857,
                       "confusion_matrix": {"tn": 70, "fp": 10, "fn": 10, "tp": 10}}
            comparisons, confusions = _table_rows(str(report_path), metrics, {0: 80, 1: 20})
        self.assertEqual(len(comparisons), 3)  # validation model, loaded test model, baseline
        self.assertEqual(len(confusions), 3)
        selected = [row for row in comparisons if row["split"] == "test" and row["is_selected"]]
        self.assertEqual(len(selected), 1)
        baseline = comparisons[-1]
        self.assertEqual(baseline["model"], "baseline_always_not_delayed")
        self.assertEqual(baseline["pr_auc"], 0.2)
        self.assertEqual(confusions[-1], {"split": "test", "model": "baseline_always_not_delayed",
                                         "tn": 80, "fp": 0, "fn": 20, "tp": 0})


if __name__ == "__main__":
    unittest.main()
