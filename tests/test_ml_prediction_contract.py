"""Pure tests for date, identifier, and model-manifest inference guards."""

import unittest

from jobs.ml.model_manifest import build_manifest
from jobs.ml.prediction_contract import (
    candidate_flight_key_columns,
    validate_batch_range,
    validate_identifier,
    validate_model_manifest,
)
from test_ml_model_manifest import _normalize


class PredictionContractTests(unittest.TestCase):
    def test_valid_range_and_inclusive_test_boundary_rejection(self):
        self.assertEqual(
            tuple(value.isoformat() for value in validate_batch_range("2015-01-01", "2015-10-31")),
            ("2015-01-01", "2015-10-31"),
        )
        for start, end in (
            ("2015-11-01", "2015-11-01"),
            ("2015-10-31", "2015-11-01"),
            ("2015-12-01", "2016-01-01"),
        ):
            with self.subTest(start=start, end=end), self.assertRaisesRegex(ValueError, "reserved"):
                validate_batch_range(start, end)

    def test_invalid_date_and_reversed_range_rejected(self):
        with self.assertRaisesRegex(ValueError, "YYYY-MM-DD"):
            validate_batch_range("2015-02-30", "2015-03-01")
        with self.assertRaisesRegex(ValueError, "on or before"):
            validate_batch_range("2015-04-01", "2015-03-31")

    def test_path_identifiers_reject_traversal_and_whitespace(self):
        self.assertEqual(validate_identifier("batch_20270101", "batch-id"), "batch_20270101")
        for value in ("", "../batch", "two words", "a/b"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                validate_identifier(value, "batch-id")

    def test_model_threshold_and_version_come_from_manifest(self):
        manifest = build_manifest(_normalize())
        self.assertEqual(validate_model_manifest(manifest, "reconstructed_v1_20261125"), 0.45)
        with self.assertRaisesRegex(ValueError, "does not match"):
            validate_model_manifest(manifest, "some-other-model")

    def test_natural_flight_key_is_explicitly_diagnostic(self):
        self.assertIn("flight_number", candidate_flight_key_columns())
        self.assertIn("tail_number", candidate_flight_key_columns())
        self.assertIn("scheduled_departure", candidate_flight_key_columns())


if __name__ == "__main__":
    unittest.main()
