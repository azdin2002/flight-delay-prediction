"""Chronological split and class weighting tests."""

import unittest

from datetime import date

from pyspark.sql import SparkSession

from jobs.ml.model_utils import (
    balanced_class_weights,
    split_eligible_flights,
    with_class_weights,
)
from jobs.ml.train_model import audit_split_counts


class MLTrainingTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("MLTrainingUnitTests")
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

    def test_split_is_chronological_and_eligibility_filtered(self):
        curated = self.spark.createDataFrame(
            [
                (date(2015, 1, 1), True, 0),
                (date(2015, 8, 31), True, 1),
                (date(2015, 9, 1), True, 0),
                (date(2015, 10, 31), True, 1),
                (date(2015, 11, 1), True, 0),
                (date(2015, 12, 31), True, 1),
                (date(2015, 2, 1), False, 1),
            ],
            "flight_date date, is_ml_eligible boolean, is_delayed int",
        )

        splits = split_eligible_flights(curated)
        counts = audit_split_counts(curated)

        self.assertEqual([splits[name].count() for name in ("train", "validation", "test")], [2, 2, 2])
        self.assertEqual(
            counts,
            {
                "train": {"rows": 2, "delayed": 1, "not_delayed": 1},
                "validation": {"rows": 2, "delayed": 1, "not_delayed": 1},
                "test": {"rows": 2, "delayed": 1, "not_delayed": 1},
            },
        )

    def test_balanced_weights_equalize_total_class_contribution(self):
        weights = balanced_class_weights({0: 80, 1: 20})
        rows = self.spark.createDataFrame(
            [(0,), (0,), (0,), (0,), (1,)], "is_delayed int"
        )
        weighted = with_class_weights(rows, {0: 0.625, 1: 2.5})
        totals = {
            int(row["is_delayed"]): row["sum(class_weight)"]
            for row in weighted.groupBy("is_delayed").sum("class_weight").collect()
        }

        self.assertAlmostEqual(weights[0], 0.625)
        self.assertAlmostEqual(weights[1], 2.5)
        self.assertAlmostEqual(totals[0], totals[1])

    def test_balanced_weights_require_both_classes(self):
        with self.assertRaisesRegex(ValueError, "both target classes"):
            balanced_class_weights({0: 4, 1: 0})


if __name__ == "__main__":
    unittest.main()
