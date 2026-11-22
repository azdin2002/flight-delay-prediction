"""Unit tests for the Flight Delay transformation rules."""

import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from jobs.etl.transform_flights import (
    EXPECTED_SOURCE_SCHEMA,
    ML_FEATURE_COLUMNS,
    ML_LABEL_COLUMN,
    count_exact_duplicate_excess_rows,
    select_ml_training_data,
    transform_flights,
    validate_source_count,
    validate_source_schema,
    write_curated_data,
)


SOURCE_SCHEMA = StructType(
    [
        StructField(
            name,
            IntegerType() if data_type == "int" else StringType(),
            nullable=True,
        )
        for name, data_type in EXPECTED_SOURCE_SCHEMA
    ]
)


def flight(**overrides):
    row = {
        "year": 2015,
        "month": 6,
        "day": 15,
        "day_of_week": 1,
        "airline": "AA",
        "flight_number": 123,
        "tail_number": "N123AA",
        "origin_airport": "JFK",
        "destination_airport": "LAX",
        "scheduled_departure": 1530,
        "departure_time": 1528,
        "departure_delay": -2,
        "taxi_out": 12,
        "wheels_off": 1540,
        "scheduled_time": 330,
        "elapsed_time": 325,
        "air_time": 300,
        "distance": 2475,
        "wheels_on": 2040,
        "taxi_in": 10,
        "scheduled_arrival": 2100,
        "arrival_time": 2050,
        "arrival_delay": 0,
        "diverted": 0,
        "cancelled": 0,
        "cancellation_reason": None,
        "air_system_delay": None,
        "security_delay": None,
        "airline_delay": None,
        "late_aircraft_delay": None,
        "weather_delay": None,
    }
    row.update(overrides)
    return tuple(row[name] for name, _ in EXPECTED_SOURCE_SCHEMA)


class TransformFlightsTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .master("local[2]")
            .appName("TransformFlightsUnitTests")
            .config("spark.ui.enabled", "false")
            .config(
                "spark.sql.warehouse.dir",
                "file:/tmp/flight-delay-unit-test-warehouse",
            )
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def transform(self, *rows):
        source = self.spark.createDataFrame(list(rows), schema=SOURCE_SCHEMA)
        return transform_flights(source)

    def test_delay_threshold_is_strictly_greater_than_15(self):
        rows = self.transform(flight(arrival_delay=15), flight(arrival_delay=16))
        result = [row.asDict() for row in rows.orderBy("arrival_delay").collect()]

        self.assertEqual([row["is_delayed"] for row in result], [0, 1])
        self.assertTrue(all(row["is_delay_rate_eligible"] for row in result))

    def test_cancelled_flight_is_preserved_but_not_eligible(self):
        rows = self.transform(
            flight(cancelled=1, arrival_delay=None, cancellation_reason="A")
        )
        result = rows.first()

        self.assertEqual(rows.count(), 1)
        self.assertIsNone(result.is_delayed)
        self.assertFalse(result.is_delay_rate_eligible)
        self.assertFalse(result.is_ml_eligible)
        self.assertEqual(result.cancelled, 1)

    def test_diverted_flight_can_count_for_delay_rate_but_not_ml(self):
        result = self.transform(flight(diverted=1, arrival_delay=16)).first()

        self.assertTrue(result.is_delay_rate_eligible)
        self.assertEqual(result.is_delayed, 1)
        self.assertFalse(result.is_ml_eligible)
        self.assertEqual(result.diverted, 1)

    def test_null_and_invalid_diverted_values_are_not_ml_eligible(self):
        rows = self.transform(
            flight(diverted=None, arrival_delay=16),
            flight(diverted=2, arrival_delay=16),
        ).collect()

        self.assertEqual(len(rows), 2)
        self.assertTrue(all(row.is_delay_rate_eligible for row in rows))
        self.assertTrue(all(row.is_ml_eligible is False for row in rows))
        self.assertIsNone(rows[0].diverted)
        self.assertIsNone(rows[1].diverted)
        self.assertIn("diverted", rows[1].invalid_numeric_fields)

    def test_missing_arrival_delay_is_unlabelled_and_ineligible(self):
        result = self.transform(flight(arrival_delay=None)).first()

        self.assertFalse(result.has_valid_arrival_delay)
        self.assertIsNone(result.is_delayed)
        self.assertFalse(result.is_delay_rate_eligible)
        self.assertFalse(result.is_ml_eligible)

    def test_invalid_date_and_scheduled_time_are_flagged_and_null_features(self):
        result = self.transform(flight(day=32, scheduled_departure=1260)).first()

        self.assertIsNone(result.flight_date)
        self.assertFalse(result.is_valid_flight_date)
        self.assertFalse(result.is_valid_scheduled_time)
        self.assertIsNone(result.scheduled_hour)
        self.assertIsNone(result.scheduled_minute)
        self.assertIsNone(result.scheduled_departure)
        self.assertIn("scheduled_departure", result.invalid_numeric_fields)
        self.assertFalse(result.is_valid_ml_predictors)
        self.assertGreaterEqual(result.invalid_numeric_field_count, 1)

    def test_out_of_domain_numeric_values_are_nulled_and_identified(self):
        result = self.transform(flight(wheels_on=2465)).first()

        self.assertIsNone(result.wheels_on)
        self.assertTrue(result.has_invalid_numeric_fields)
        self.assertIn("wheels_on", result.invalid_numeric_fields)

    def test_null_and_out_of_domain_predictors_block_ml_eligibility(self):
        rows = self.transform(
            flight(airline=None, origin_airport="", distance=None),
            flight(month=13, day_of_week=8, scheduled_departure=2460, distance=0),
        ).collect()

        self.assertEqual(len(rows), 2)
        self.assertTrue(all(not row.is_valid_ml_predictors for row in rows))
        self.assertTrue(all(not row.is_ml_eligible for row in rows))

    def test_ml_projection_has_allowlist_and_excludes_leakage_columns(self):
        curated = self.transform(flight(arrival_delay=16, departure_delay=25))
        ml_rows = select_ml_training_data(curated)

        self.assertEqual(
            ml_rows.columns,
            [*ML_FEATURE_COLUMNS, ML_LABEL_COLUMN],
        )
        self.assertEqual(ml_rows.columns[-1], "is_delayed")
        for leaked in (
            "departure_delay",
            "arrival_delay",
            "air_system_delay",
            "security_delay",
            "airline_delay",
            "late_aircraft_delay",
            "weather_delay",
        ):
            self.assertNotIn(leaked, ml_rows.columns)
        self.assertEqual(ml_rows.count(), 1)

    def test_record_preservation_and_exact_duplicate_detection(self):
        source = self.spark.createDataFrame(
            [flight(), flight(), flight(cancelled=1, arrival_delay=None)],
            schema=SOURCE_SCHEMA,
        )
        curated = transform_flights(source)

        self.assertEqual(curated.count(), source.count())
        self.assertEqual(count_exact_duplicate_excess_rows(source), 1)

    def test_source_schema_mismatch_fails(self):
        wrong_schema = StructType([StructField("unexpected", StringType(), True)])
        wrong_source = self.spark.createDataFrame([], schema=wrong_schema)

        with self.assertRaisesRegex(RuntimeError, "Source schema mismatch"):
            validate_source_schema(wrong_source)

    def test_source_count_mismatch_fails(self):
        with self.assertRaisesRegex(RuntimeError, "Source count mismatch"):
            validate_source_count(actual_count=2, expected_count=3)

    def test_existing_output_target_is_refused_without_overwrite(self):
        curated = self.transform(flight())
        with TemporaryDirectory(prefix="flight-delay-target-guard-") as temp_dir:
            target = Path(temp_dir) / "existing-output"
            target.mkdir()
            sentinel = target / "preserve.txt"
            sentinel.write_text("keep this content", encoding="utf-8")

            with self.assertRaisesRegex(FileExistsError, "refusing to overwrite"):
                write_curated_data(curated, target.as_uri())

            self.assertEqual(sentinel.read_text(encoding="utf-8"), "keep this content")

    def test_local_parquet_partition_columns_are_airline_then_month(self):
        curated = self.transform(
            flight(airline="AA", month=6),
            flight(airline="WN", month=7),
        )
        with TemporaryDirectory(prefix="flight-delay-partition-test-") as temp_dir:
            target = Path(temp_dir) / "partitioned"
            target_uri = target.as_uri()
            write_curated_data(curated, target_uri)

            parquet_files = list(target.rglob("*.parquet"))
            self.assertTrue(parquet_files)
            relative_partition_paths = {
                tuple(path.parent.relative_to(target).parts)
                for path in parquet_files
            }
            self.assertEqual(
                relative_partition_paths,
                {("airline=AA", "month=6"), ("airline=WN", "month=7")},
            )

            read_back = self.spark.read.parquet(target_uri)
            self.assertIn("airline", read_back.columns)
            self.assertIn("month", read_back.columns)
            self.assertEqual(read_back.count(), 2)


if __name__ == "__main__":
    unittest.main()
