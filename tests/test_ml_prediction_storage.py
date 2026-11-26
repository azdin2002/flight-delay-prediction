"""Pure storage-layout and Hive-registration tests; no HDFS or Hive access."""

import unittest
from pathlib import Path
import re
from unittest.mock import Mock

from jobs.ml.hive_predictions import (
    partition_registration_statements,
    registration_action,
)
from jobs.ml.prediction_storage import (
    HIVE_PARTITION_COLUMNS,
    PHYSICAL_PARQUET_COLUMNS,
    batch_destination,
    build_batch_manifest,
    assert_no_overlapping_batches,
    promote_prediction_batch_hdfs,
    stage_prediction_batch_hdfs,
    validate_batch_manifest,
)


class PredictionStorageTests(unittest.TestCase):
    def _manifest(self):
        return build_batch_manifest(
            source_path="hdfs://namenode:9000/curated/",
            model_version="reconstructed_v1_20261125",
            batch_id="batch-20261201",
            start_date="2015-06-01",
            end_date="2015-06-30",
            input_rows=12,
            valid_rows=10,
            rejected_rows=2,
            output_path=(
                "hdfs://namenode:9000/flight-delay/predictions/arrival_delay/"
                "batch_id=batch-20261201"
            ),
            files=[
                "model_version=reconstructed_v1_20261125/flight_year=2015/"
                "flight_month=6/part-00000.parquet"
            ],
        )

    def test_batch_path_and_partition_manifest(self):
        manifest = self._manifest()
        self.assertEqual(
            batch_destination(
                "hdfs://namenode:9000/flight-delay/predictions/arrival_delay",
                "batch-20261201",
            ),
            manifest["output_path"],
        )
        self.assertEqual(manifest["partition_columns"], list(HIVE_PARTITION_COLUMNS))
        self.assertEqual(manifest["physical_parquet_columns"], list(PHYSICAL_PARQUET_COLUMNS))
        self.assertEqual(manifest["partitions"][0]["flight_month"], 6)
        validate_batch_manifest(
            manifest,
            output_root="hdfs://namenode:9000/flight-delay/predictions/arrival_delay",
            batch_id="batch-20261201",
            model_version="reconstructed_v1_20261125",
        )

    def test_counts_and_test_period_are_validated(self):
        with self.assertRaisesRegex(ValueError, "equal"):
            build_batch_manifest(
                source_path="source",
                model_version="v1",
                batch_id="b1",
                start_date="2015-06-01",
                end_date="2015-06-30",
                input_rows=3,
                valid_rows=2,
                rejected_rows=0,
                output_path="hdfs://namenode:9000/pred/batch_id=b1",
                files=["model_version=v1/flight_year=2015/flight_month=6/part.parquet"],
            )
        manifest = self._manifest()
        manifest["period"] = {"start_date": "2015-10-31", "end_date": "2015-11-01"}
        with self.assertRaisesRegex(ValueError, "reserved"):
            validate_batch_manifest(
                manifest,
                output_root="hdfs://namenode:9000/flight-delay/predictions/arrival_delay",
                batch_id="batch-20261201",
                model_version="reconstructed_v1_20261125",
            )

    def test_hive_registration_is_manifest_scoped_and_explicit(self):
        plan = partition_registration_statements(
            self._manifest(), existing_partition_locations={}
        )
        self.assertEqual(len(plan), 1)
        self.assertIn("ADD PARTITION", plan[0]["statement"])
        self.assertIn("flight_month=6", plan[0]["location"])
        self.assertNotIn("MSCK REPAIR", plan[0]["statement"])
        existing = {plan[0]["partition"]: plan[0]["location"]}
        self.assertEqual(
            partition_registration_statements(
                self._manifest(), existing_partition_locations=existing
            ),
            [],
        )

    def test_partition_location_conflict_fails_and_exact_match_skips(self):
        self.assertEqual(registration_action(None, "hdfs://n/p1"), "add")
        self.assertEqual(registration_action("hdfs://n/p1/", "hdfs://n/p1"), "skip")
        with self.assertRaisesRegex(ValueError, "already exists"):
            registration_action("hdfs://n/other", "hdfs://n/p1")

    def test_overlapping_prediction_period_for_same_model_is_rejected(self):
        previous = {
            "model_version": "reconstructed_v1_20261125",
            "period": {"start_date": "2015-06-01", "end_date": "2015-06-30"},
        }
        with self.assertRaisesRegex(ValueError, "overlaps"):
            assert_no_overlapping_batches(
                model_version="reconstructed_v1_20261125",
                start_date="2015-06-15",
                end_date="2015-07-01",
                existing_manifests=[previous],
            )
        assert_no_overlapping_batches(
            model_version="another_model_version",
            start_date="2015-06-15",
            end_date="2015-07-01",
            existing_manifests=[previous],
        )

    def test_reviewed_hive_ddl_separates_data_and_partition_columns(self):
        sql = (Path(__file__).parents[1] / "sql/ml/register_predictions.sql").read_text()
        body = sql.split("PARTITIONED BY", 1)[0].split("(", 1)[1]
        data_columns = set(re.findall(r"^\s*([a-z_]+)\s+(?:STRING|DATE|INT|DOUBLE|TIMESTAMP)", body, re.M))
        self.assertFalse(data_columns.intersection(HIVE_PARTITION_COLUMNS))
        self.assertIn("CREATE EXTERNAL TABLE flight_delay.arrival_delay_predictions", sql)
        self.assertNotIn("CREATE EXTERNAL TABLE IF NOT EXISTS", sql)
        executable = "\n".join(line for line in sql.splitlines() if not line.lstrip().startswith("--"))
        self.assertNotIn("MSCK REPAIR TABLE", executable)

    def test_hdfs_stage_and_promotion_require_distinct_approval(self):
        with self.assertRaisesRegex(PermissionError, "explicit authorization"):
            stage_prediction_batch_hdfs(
                Mock(),
                Mock(),
                output_root="hdfs://namenode:9000/flight-delay/predictions/arrival_delay",
                source_path="hdfs://namenode:9000/curated/",
                batch_id="batch-20261201",
                model_version="reconstructed_v1_20261125",
                start_date="2015-06-01",
                end_date="2015-06-30",
                input_rows=1,
                valid_rows=1,
                rejected_rows=0,
            )
        with self.assertRaisesRegex(PermissionError, "explicit approval"):
            promote_prediction_batch_hdfs(
                Mock(),
                staging_path="hdfs://namenode:9000/staging",
                output_root="hdfs://namenode:9000/flight-delay/predictions/arrival_delay",
                batch_id="batch-20261201",
                model_version="reconstructed_v1_20261125",
            )


if __name__ == "__main__":
    unittest.main()
