"""Small-data checks for ML metrics and threshold selection."""

import unittest

from pyspark.ml.linalg import VectorUDT, Vectors
from pyspark.sql import SparkSession
from pyspark.sql.types import IntegerType, StructField, StructType

from jobs.ml.evaluate_model import (
    confusion_metrics_at_threshold,
    majority_baseline_metrics,
    select_f1_threshold,
    threshold_metrics,
)


class MLEvaluationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("MLEvaluationUnitTests")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.catalogImplementation", "in-memory")
            .config("spark.sql.warehouse.dir", "file:/tmp/flight-delay-unit-test-warehouse")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_threshold_metrics_and_confusion_matrix(self):
        scored = self.spark.createDataFrame(
            [
                (0, Vectors.dense([0.8, 0.2]), Vectors.dense([1.0, 0.0])),
                (0, Vectors.dense([0.2, 0.8]), Vectors.dense([0.0, 1.0])),
                (1, Vectors.dense([0.6, 0.4]), Vectors.dense([0.5, 0.5])),
                (1, Vectors.dense([0.1, 0.9]), Vectors.dense([0.0, 1.0])),
            ],
            StructType(
                [
                    StructField("is_delayed", IntegerType()),
                    StructField("probability", VectorUDT()),
                    StructField("rawPrediction", VectorUDT()),
                ]
            ),
        )

        metrics = confusion_metrics_at_threshold(scored, 0.5)

        self.assertEqual(metrics["confusion_matrix"], {"tn": 1, "fp": 1, "fn": 1, "tp": 1})
        self.assertEqual(metrics["accuracy"], 0.5)
        self.assertEqual(metrics["precision"], 0.5)
        self.assertEqual(metrics["recall"], 0.5)
        self.assertEqual(metrics["f1"], 0.5)

    def test_threshold_selection_uses_f1_then_precision_then_recall(self):
        candidates = threshold_metrics(
            self.spark.createDataFrame(
                [
                    (0, Vectors.dense([0.9, 0.1]), Vectors.dense([1.0, 0.0])),
                    (0, Vectors.dense([0.6, 0.4]), Vectors.dense([1.0, 0.0])),
                    (1, Vectors.dense([0.4, 0.6]), Vectors.dense([0.0, 1.0])),
                    (1, Vectors.dense([0.2, 0.8]), Vectors.dense([0.0, 1.0])),
                ],
                StructType(
                    [
                        StructField("is_delayed", IntegerType()),
                        StructField("probability", VectorUDT()),
                        StructField("rawPrediction", VectorUDT()),
                    ]
                ),
            ),
            (0.5, 0.7),
        )

        selected = select_f1_threshold(candidates)

        self.assertEqual(selected["threshold"], 0.5)
        self.assertEqual(selected["f1"], 1.0)

    def test_majority_baseline_exposes_imbalance_and_zero_delayed_recall(self):
        metrics = majority_baseline_metrics({0: 8, 1: 2})

        self.assertEqual(metrics["accuracy"], 0.8)
        self.assertEqual(metrics["precision"], 0.0)
        self.assertEqual(metrics["recall"], 0.0)
        self.assertEqual(metrics["f1"], 0.0)
        self.assertEqual(metrics["roc_auc"], 0.5)
        self.assertEqual(metrics["pr_auc"], 0.2)
        self.assertEqual(metrics["confusion_matrix"], {"tn": 8, "fp": 0, "fn": 2, "tp": 0})


if __name__ == "__main__":
    unittest.main()
