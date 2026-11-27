"""Regression test for the feature-importance aggregation in stage2_persist.

No Spark cluster is required: the aggregation block is read from the
production source and executed against a small synthetic vector.
"""

from __future__ import annotations

import pathlib
import textwrap
import unittest

SOURCE = pathlib.Path(__file__).resolve().parents[1] / "jobs" / "ml" / "stage2_persist.py"
CATEGORICAL = ("airline", "origin_airport", "destination_airport")
NUMERIC = ("month", "day", "day_of_week", "scheduled_hour", "scheduled_minute", "distance")


def aggregate_from_source(names: list[str], values: list[float]) -> dict[str, float]:
    text = SOURCE.read_text(encoding="utf-8")
    start = text.index("        aggregate = {name: 0.0 for name in")
    end = text.index("        importance = [", start)
    block = textwrap.dedent(text[start:end])
    namespace = {
        "CATEGORICAL_FEATURE_COLUMNS": CATEGORICAL,
        "NUMERIC_FEATURE_COLUMNS": NUMERIC,
        "names": names,
        "values": values,
    }
    exec(block, namespace)
    return namespace["aggregate"]


class FeatureImportanceAggregationTest(unittest.TestCase):
    def test_categorical_importances_are_kept_and_total_is_one(self) -> None:
        names = [
            "airline__index=category_index_0",
            "origin_airport__index=category_index_0",
            "destination_airport__index=category_index_0",
            "month",
            "day",
            "day_of_week",
            "scheduled_hour",
            "scheduled_minute",
            "distance",
        ]
        values = [0.2, 0.2, 0.1, 0.1, 0.1, 0.1, 0.1, 0.05, 0.05]
        self.assertAlmostEqual(sum(values), 1.0, delta=1e-9)

        aggregate = aggregate_from_source(names, values)
        self.assertEqual(len(aggregate), 9)
        self.assertAlmostEqual(sum(aggregate.values()), 1.0, delta=1e-9)
        for feature in CATEGORICAL:
            self.assertGreater(aggregate[feature], 0.0)
        self.assertAlmostEqual(aggregate["airline"], 0.2, delta=1e-9)
        self.assertAlmostEqual(aggregate["origin_airport"], 0.2, delta=1e-9)
        self.assertAlmostEqual(aggregate["destination_airport"], 0.1, delta=1e-9)


if __name__ == "__main__":
    unittest.main()
