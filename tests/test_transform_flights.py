"""Unit tests for the Flight Delay transformation rules."""

import csv
import io
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from jobs.etl.transform_flights import (
    EXPECTED_SOURCE_SCHEMA,
    DEFAULT_APP_NAME,
    DEFAULT_SHUFFLE_PARTITIONS,
    ML_FEATURE_COLUMNS,
    ML_LABEL_COLUMN,
    OUTPUT_PATH,
    SOURCE_PATH_COLUMN,
    SOURCE_RECORD_ID_COLUMN,
    add_source_record_id,
    collect_quality_metrics,
    collect_shuffle_partition_metrics,
    count_exact_duplicate_excess_rows,
    is_write_authorized,
    parse_arguments,
    repartition_for_output,
    select_ml_training_data,
    transform_flights,
    validate_source_count,
    validate_source_record_ids,
    validate_source_schema,
    write_curated_data,
)
from jobs.etl import transform_flights as etl


SOURCE_SCHEMA = StructType(
    [
        StructField(
            name,
            IntegerType() if data_type == "int" else StringType(),
            nullable=True,
        )
        for name, data_type in EXPECTED_SOURCE_SCHEMA
    ]
    + [StructField("_source_file_path", StringType(), nullable=True)]
)


def flight(**overrides):
    source_path = overrides.pop(
        SOURCE_PATH_COLUMN,
        "file:///synthetic/flights/part-00000.csv",
    )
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
    return tuple(row[name] for name, _ in EXPECTED_SOURCE_SCHEMA) + (source_path,)


class TransformFlightsTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark_scratch = TemporaryDirectory(prefix="flight-delay-transform-spark-")
        cls.spark = (
            SparkSession.builder
            .master("local[2]")
            .appName("TransformFlightsUnitTests")
            .config("spark.ui.enabled", "false")
            .config(
                "spark.sql.warehouse.dir",
                (Path(cls.spark_scratch.name) / "warehouse").as_uri(),
            )
            .config("spark.local.dir", cls.spark_scratch.name)
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        cls.spark_scratch.cleanup()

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
        rows.sort(key=lambda row: "diverted" in row.invalid_numeric_fields)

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

    def test_record_preservation_keeps_duplicate_source_rows(self):
        source = self.spark.createDataFrame(
            [flight(), flight(), flight(cancelled=1, arrival_delay=None)],
            schema=SOURCE_SCHEMA,
        )
        curated = transform_flights(source)

        self.assertEqual(curated.count(), source.count())

    def test_exact_duplicate_detection_counts_excess_rows(self):
        source = self.spark.createDataFrame(
            [flight(), flight(), flight(cancelled=1, arrival_delay=None)],
            schema=SOURCE_SCHEMA,
        )
        self.assertEqual(count_exact_duplicate_excess_rows(source), 1)

    def test_main_etl_skips_exact_duplicate_detection_and_checks_row_counts(self):
        source = self.spark.createDataFrame(
            [flight(), flight()],
            schema=SOURCE_SCHEMA,
        )
        output = io.StringIO()
        stage_path = (
            "hdfs://namenode:9000/flight-delay/processed/staging/unit-test/"
        )

        with (
            patch.object(etl, "create_spark_session", return_value=self.spark),
            patch.object(
                etl,
                "parse_arguments",
                return_value=parse_arguments(
                    [
                        "--dry-run",
                        "--shuffle-partitions",
                        "4",
                        "--output-path",
                        stage_path,
                        "--app-name",
                        "FlightDelayDryRunUnitTest",
                    ]
                ),
            ),
            patch.object(etl, "hdfs_path_exists", return_value=False) as target_check,
            patch.object(etl, "verify_remote_source", return_value=source),
            patch.object(etl, "EXPECTED_SOURCE_COUNT", 2),
            patch.object(
                etl,
                "validate_source_count",
                side_effect=lambda actual_count: validate_source_count(
                    actual_count,
                    expected_count=2,
                ),
            ),
            patch.object(
                etl,
                "count_exact_duplicate_excess_rows",
                side_effect=AssertionError(
                    "main ETL must not run exact duplicate detection"
                ),
            ) as duplicate_check,
            patch.object(
                etl,
                "write_curated_data",
                side_effect=AssertionError("dry run must not call the writer"),
            ) as writer_call,
            patch.object(
                DataFrame,
                "write",
                new=property(
                    lambda _self: (_ for _ in ()).throw(
                        AssertionError("dry run must not access DataFrame.write")
                    )
                ),
            ),
            patch.object(SparkSession, "stop"),
            redirect_stdout(output),
        ):
            etl.main()

        duplicate_check.assert_not_called()
        writer_call.assert_not_called()
        target_check.assert_called_once_with(self.spark, stage_path)
        self.assertIn(f"Output target: {stage_path}", output.getvalue())
        self.assertIn(
            "Source row count: expected=2, actual=2 [PASS]",
            output.getvalue(),
        )
        self.assertIn("Output row count: 2", output.getvalue())
        self.assertIn("DRY RUN PASSED", output.getvalue())

    def test_main_passes_custom_output_path_to_guard_and_writer(self):
        source = self.spark.createDataFrame([flight()], schema=SOURCE_SCHEMA)
        stage_path = (
            "hdfs://namenode:9000/flight-delay/processed/staging/write-test/"
        )
        args = parse_arguments(
            [
                "--write",
                "--shuffle-partitions",
                "7",
                "--output-path",
                stage_path,
            ]
        )
        output = io.StringIO()

        with (
            patch.object(etl, "create_spark_session", return_value=self.spark),
            patch.object(etl, "parse_arguments", return_value=args),
            patch.object(etl, "hdfs_path_exists", return_value=False) as target_check,
            patch.object(etl, "verify_remote_source", return_value=source),
            patch.object(etl, "EXPECTED_SOURCE_COUNT", 1),
            patch.object(
                etl,
                "validate_source_count",
                side_effect=lambda actual_count: validate_source_count(
                    actual_count,
                    expected_count=1,
                ),
            ),
            patch.object(etl, "write_curated_data") as writer_call,
            patch.object(SparkSession, "stop"),
            redirect_stdout(output),
        ):
            etl.main()

        target_check.assert_called_once_with(self.spark, stage_path)
        writer_call.assert_called_once()
        self.assertEqual(
            writer_call.call_args.args[0].columns[: len(source.columns)],
            [name for name, _ in EXPECTED_SOURCE_SCHEMA] + ["source_record_id"],
        )
        self.assertEqual(writer_call.call_args.kwargs["output_path"], stage_path)
        self.assertEqual(writer_call.call_args.kwargs["shuffle_partitions"], 7)
        self.assertIs(writer_call.call_args.kwargs["write_authorized"], True)

    def test_main_rejects_existing_custom_output_target_before_source_read(self):
        source_path = (
            "hdfs://namenode:9000/flight-delay/processed/staging/existing/"
        )
        args = parse_arguments(["--write", "--output-path", source_path])
        with (
            patch.object(etl, "create_spark_session", return_value=self.spark),
            patch.object(etl, "parse_arguments", return_value=args),
            patch.object(etl, "hdfs_path_exists", return_value=True) as target_check,
            patch.object(etl, "verify_remote_source") as source_read,
            patch.object(etl, "write_curated_data") as writer_call,
            patch.object(SparkSession, "stop"),
            redirect_stdout(io.StringIO()),
        ):
            with self.assertRaisesRegex(FileExistsError, "refusing to overwrite"):
                etl.main()

        target_check.assert_called_once_with(self.spark, source_path)
        source_read.assert_not_called()
        writer_call.assert_not_called()

    def test_write_curated_data_uses_custom_target_and_errorifexists(self):
        stage_path = (
            "hdfs://namenode:9000/flight-delay/processed/staging/writer-test/"
        )

        class RecordingWriter:
            def __init__(self):
                self.format_name = None
                self.write_mode = None
                self.partition_columns = None
                self.saved_path = None

            def format(self, name):
                self.format_name = name
                return self

            def mode(self, name):
                self.write_mode = name
                return self

            def partitionBy(self, *columns):
                self.partition_columns = columns
                return self

            def save(self, path):
                self.saved_path = path

        writer = RecordingWriter()

        class FakeDataFrame:
            sparkSession = object()

            @property
            def write(self):
                return writer

        curated = FakeDataFrame()
        with (
            patch.object(etl, "hdfs_path_exists", return_value=False) as target_check,
            patch.object(etl, "repartition_for_output", return_value=curated),
        ):
            write_curated_data(
                curated,
                output_path=stage_path,
                shuffle_partitions=7,
                write_authorized=True,
            )

        target_check.assert_called_once_with(curated.sparkSession, stage_path)
        self.assertEqual(writer.format_name, "parquet")
        self.assertEqual(writer.write_mode, "errorifexists")
        self.assertEqual(writer.partition_columns, ("airline", "month"))
        self.assertEqual(writer.saved_path, stage_path)

    def test_custom_target_exists_refuses_before_writer_access(self):
        stage_path = (
            "hdfs://namenode:9000/flight-delay/processed/staging/already-exists/"
        )

        class WriterMustNotBeAccessed:
            sparkSession = object()

            @property
            def write(self):
                raise AssertionError("writer must not be accessed")

        curated = WriterMustNotBeAccessed()
        with patch.object(etl, "hdfs_path_exists", return_value=True) as target_check:
            with self.assertRaisesRegex(FileExistsError, "refusing to overwrite"):
                write_curated_data(
                    curated,
                    output_path=stage_path,
                    write_authorized=True,
                )
        target_check.assert_called_once_with(curated.sparkSession, stage_path)

    def test_default_output_path_targets_source_id_migration_and_app_name_is_stable(self):
        args = parse_arguments(["--dry-run"])
        self.assertEqual(
            OUTPUT_PATH,
            "hdfs://namenode:9000/flight-delay/processed/flights_partitioned_source_id_v1/",
        )
        self.assertEqual(args.output_path, OUTPUT_PATH)
        self.assertEqual(DEFAULT_APP_NAME, "FlightDelayETL")
        self.assertEqual(args.app_name, DEFAULT_APP_NAME)

    def test_default_app_name_is_applied_to_spark_builder(self):
        builder = Mock()
        builder.appName.return_value = builder
        builder.config.return_value = builder
        builder.enableHiveSupport.return_value = builder
        expected_session = Mock()
        expected_session.sparkContext.appName = DEFAULT_APP_NAME
        builder.getOrCreate.return_value = expected_session
        fake_spark_session = Mock()
        fake_spark_session.builder = builder

        with patch.object(etl, "SparkSession", fake_spark_session):
            result = etl.create_spark_session()

        builder.appName.assert_called_once_with(DEFAULT_APP_NAME)
        builder.config.assert_called_once_with("spark.cores.max", "1")
        builder.enableHiveSupport.assert_called_once_with()
        self.assertIs(result, expected_session)

    def test_custom_app_name_is_applied_to_spark_builder(self):
        builder = Mock()
        builder.appName.return_value = builder
        builder.config.return_value = builder
        builder.enableHiveSupport.return_value = builder
        expected_session = Mock()
        expected_session.sparkContext.appName = "StagingWriteRun123"
        builder.getOrCreate.return_value = expected_session
        fake_spark_session = Mock()
        fake_spark_session.builder = builder

        with patch.object(etl, "SparkSession", fake_spark_session):
            result = etl.create_spark_session("StagingWriteRun123")

        builder.appName.assert_called_once_with("StagingWriteRun123")
        builder.config.assert_called_once_with("spark.cores.max", "1")
        builder.enableHiveSupport.assert_called_once_with()
        self.assertIs(result, expected_session)

    def test_empty_or_invalid_output_path_and_app_name_are_rejected(self):
        invalid_args = (
            ["--dry-run", "--output-path", ""],
            ["--dry-run", "--output-path", "   "],
            ["--dry-run", "--output-path", "/relative/path"],
            ["--dry-run", "--output-path", "hdfs://namenode:9000"],
            ["--dry-run", "--output-path", "file:///tmp/output"],
            ["--dry-run", "--output-path", "hdfs://user@namenode:9000/path"],
            ["--dry-run", "--output-path", "hdfs://namenode:9000/a/../b"],
            ["--dry-run", "--output-path", "hdfs://namenode:9000/a b"],
            ["--dry-run", "--output-path", "hdfs://namenode:9000/path?query=1"],
            ["--dry-run", "--app-name", ""],
            ["--dry-run", "--app-name", "   "],
        )
        for argv in invalid_args:
            with self.subTest(argv=argv), redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit):
                    parse_arguments(list(argv))

    def test_source_schema_mismatch_fails(self):
        wrong_schema = StructType([StructField("unexpected", StringType(), True)])
        wrong_source = self.spark.createDataFrame([], schema=wrong_schema)

        with self.assertRaisesRegex(RuntimeError, "Source schema mismatch"):
            validate_source_schema(wrong_source)

    def test_source_count_mismatch_fails(self):
        with self.assertRaisesRegex(RuntimeError, "Source count mismatch"):
            validate_source_count(actual_count=2, expected_count=3)

    def test_shuffle_partition_count_defaults_to_64(self):
        args = parse_arguments(["--dry-run"])
        self.assertEqual(DEFAULT_SHUFFLE_PARTITIONS, 64)
        self.assertEqual(args.shuffle_partitions, 64)

    def test_unauthorized_writer_invocation_fails_before_accessing_writer(self):
        class WriterAccessMustFail:
            writer_accessed = False

            @property
            def write(self):
                self.writer_accessed = True
                raise AssertionError("Parquet writer must not be accessed")

        curated = WriterAccessMustFail()
        with self.assertRaisesRegex(PermissionError, "not authorized"):
            write_curated_data(curated, write_authorized=False)

        self.assertFalse(curated.writer_accessed)

    def test_truthy_non_boolean_write_authorization_is_rejected(self):
        class WriterAccessMustFail:
            @property
            def write(self):
                raise AssertionError("Parquet writer must not be accessed")

        with self.assertRaisesRegex(PermissionError, "not authorized"):
            write_curated_data(
                WriterAccessMustFail(),
                write_authorized="yes",
            )

    def test_dry_run_cannot_authorize_writer(self):
        args = parse_arguments(["--dry-run"])

        self.assertFalse(is_write_authorized(args))

        class WriterAccessMustFail:
            writer_accessed = False

            @property
            def write(self):
                self.writer_accessed = True
                raise AssertionError("Parquet writer must not be accessed")

        curated = WriterAccessMustFail()
        with self.assertRaisesRegex(PermissionError, "not authorized"):
            write_curated_data(
                curated,
                write_authorized=is_write_authorized(args),
            )
        self.assertFalse(curated.writer_accessed)

    def test_explicit_write_mode_is_the_only_mode_that_authorizes_output(self):
        self.assertTrue(is_write_authorized(parse_arguments(["--write"])))
        self.assertFalse(is_write_authorized(parse_arguments(["--dry-run"])))

    def test_custom_positive_shuffle_partition_count_is_accepted(self):
        args = parse_arguments(["--dry-run", "--shuffle-partitions", "7"])
        self.assertEqual(args.shuffle_partitions, 7)

    def test_zero_and_negative_shuffle_partition_counts_are_rejected(self):
        for value in ("0", "-2"):
            with self.subTest(value=value):
                with self.assertRaises(SystemExit):
                    parse_arguments(["--dry-run", "--shuffle-partitions", value])

    def test_keyed_repartition_plan_and_partition_count(self):
        source = self.spark.createDataFrame(
            [
                flight(airline="AA", month=1),
                flight(airline="AA", month=2),
                flight(airline="WN", month=1),
            ],
            schema=SOURCE_SCHEMA,
        )
        curated = transform_flights(source)
        repartitioned = repartition_for_output(curated, 7)

        plan = repartitioned._jdf.queryExecution().executedPlan().toString().lower()
        self.assertIn("hashpartitioning(", plan)
        self.assertIn("airline#", plan)
        self.assertIn("month#", plan)
        self.assertEqual(repartitioned.rdd.getNumPartitions(), 7)

    def test_each_airline_month_key_maps_to_one_shuffle_partition(self):
        source = self.spark.createDataFrame(
            [
                flight(airline="AA", month=1),
                flight(airline="AA", month=1, flight_number=124),
                flight(airline="AA", month=2),
                flight(airline="WN", month=1),
                flight(airline="WN", month=2),
            ],
            schema=SOURCE_SCHEMA,
        )
        repartitioned = repartition_for_output(transform_flights(source), 7)
        key_partition_counts = (
            repartitioned.select(
                "airline",
                "month",
                F.spark_partition_id().alias("partition_id"),
            )
            .groupBy("airline", "month")
            .agg(F.countDistinct("partition_id").alias("partition_count"))
            .collect()
        )

        self.assertTrue(key_partition_counts)
        self.assertTrue(
            all(row.partition_count == 1 for row in key_partition_counts)
        )

    def test_shuffle_metrics_cover_all_rows_and_partitions(self):
        source = self.spark.createDataFrame(
            [
                flight(airline="AA", month=1),
                flight(airline="AA", month=1, flight_number=124),
                flight(airline="WN", month=2),
            ],
            schema=SOURCE_SCHEMA,
        )
        repartitioned = repartition_for_output(transform_flights(source), 5)

        metrics = collect_shuffle_partition_metrics(repartitioned)

        self.assertEqual(metrics["shuffle_partition_count"], 5)
        self.assertEqual(metrics["row_count"], 3)
        self.assertEqual(len(metrics["distribution"]), 5)
        self.assertEqual(
            sum(part["rows"] for part in metrics["distribution"]),
            3,
        )
        self.assertEqual(
            metrics["partitions_with_multiple_keys"],
            sum(part["distinct_keys"] > 1 for part in metrics["distribution"]),
        )

    def test_transform_output_columns_and_types_remain_stable(self):
        source = self.spark.createDataFrame([flight()], schema=SOURCE_SCHEMA)
        curated = transform_flights(source)
        source_columns = [name for name, _ in EXPECTED_SOURCE_SCHEMA]
        projected_columns = source_columns + ["source_record_id"]
        appended_columns = [
            "invalid_numeric_fields",
            "invalid_numeric_field_count",
            "has_invalid_numeric_fields",
            "flight_date",
            "is_valid_flight_date",
            "is_valid_scheduled_time",
            "scheduled_hour",
            "scheduled_minute",
            "has_valid_arrival_delay",
            "is_delay_rate_eligible",
            "is_delayed",
            "is_valid_ml_predictors",
            "is_ml_eligible",
        ]

        self.assertEqual(curated.columns, projected_columns + appended_columns)
        for field_name in source_columns:
            self.assertEqual(
                curated.schema[field_name].dataType,
                source.schema[field_name].dataType,
            )
        self.assertIsInstance(curated.schema["flight_date"].dataType, DateType)
        self.assertIsInstance(curated.schema[SOURCE_RECORD_ID_COLUMN].dataType, StringType)
        self.assertNotIn(SOURCE_PATH_COLUMN, curated.columns)
        for field_name in (
            "is_valid_flight_date",
            "is_valid_scheduled_time",
            "has_valid_arrival_delay",
            "is_delay_rate_eligible",
            "is_valid_ml_predictors",
            "is_ml_eligible",
            "has_invalid_numeric_fields",
        ):
            self.assertIsInstance(curated.schema[field_name].dataType, BooleanType)
        for field_name in (
            "scheduled_hour",
            "scheduled_minute",
            "is_delayed",
            "invalid_numeric_field_count",
        ):
            self.assertIsInstance(curated.schema[field_name].dataType, IntegerType)

    def test_source_record_ids_are_reproducible_and_preserve_exact_duplicates(self):
        duplicate = flight()
        second_file = flight(
            _source_file_path=(
                "file:///synthetic/flights/part-00001.csv"
            )
        )
        first = self.spark.createDataFrame(
            [duplicate, duplicate, second_file], schema=SOURCE_SCHEMA
        )
        reordered = self.spark.createDataFrame(
            [second_file, duplicate, duplicate], schema=SOURCE_SCHEMA
        )

        first_ids = sorted(
            row[SOURCE_RECORD_ID_COLUMN]
            for row in add_source_record_id(first)
            .select(SOURCE_RECORD_ID_COLUMN)
            .collect()
        )
        replayed_ids = sorted(
            row[SOURCE_RECORD_ID_COLUMN]
            for row in add_source_record_id(reordered)
            .select(SOURCE_RECORD_ID_COLUMN)
            .collect()
        )

        self.assertEqual(first_ids, replayed_ids)
        self.assertEqual(len(first_ids), 3)
        self.assertEqual(len(set(first_ids)), 3)
        metrics = validate_source_record_ids(transform_flights(first))
        self.assertEqual(metrics["duplicate_excess_ids"], 0)

        fresh_session = self.spark.newSession()
        fresh_ids = sorted(
            row[SOURCE_RECORD_ID_COLUMN]
            for row in add_source_record_id(
                fresh_session.createDataFrame(
                    [duplicate, duplicate, second_file], schema=SOURCE_SCHEMA
                )
            )
            .select(SOURCE_RECORD_ID_COLUMN)
            .collect()
        )
        self.assertEqual(first_ids, fresh_ids)

    def test_typed_row_serialization_handles_special_strings_and_numeric_values(self):
        rows = [
            flight(airline=" A\u001f雪 ", flight_number=124),
            flight(airline="A", flight_number=124),
            flight(airline="", flight_number=125),
        ]
        source = self.spark.createDataFrame(rows, schema=SOURCE_SCHEMA)
        ids = [
            row[SOURCE_RECORD_ID_COLUMN]
            for row in add_source_record_id(source).select(SOURCE_RECORD_ID_COLUMN).collect()
        ]
        self.assertEqual(len(ids), len(set(ids)))

    def test_source_record_id_validation_rejects_null_and_duplicate_ids(self):
        from pyspark.sql.types import StructField, StructType

        schema = StructType([StructField(SOURCE_RECORD_ID_COLUMN, StringType(), True)])
        with self.assertRaisesRegex(RuntimeError, "null=1"):
            validate_source_record_ids(self.spark.createDataFrame([(None,)], schema))
        with self.assertRaisesRegex(RuntimeError, "duplicate_excess=1"):
            validate_source_record_ids(
                self.spark.createDataFrame([("same",), ("same",)], schema)
            )

    def test_quality_metrics_enforce_source_id_integrity_in_the_etl_pass(self):
        source = self.spark.createDataFrame(
            [flight(flight_number=123), flight(flight_number=124)],
            schema=SOURCE_SCHEMA,
        )
        curated = transform_flights(source)

        metrics = collect_quality_metrics(source, curated)

        self.assertEqual(metrics["output_row_count"], 2)
        self.assertEqual(metrics["non_null_source_record_ids"], 2)
        self.assertEqual(metrics["distinct_source_record_ids"], 2)
        self.assertEqual(metrics["duplicate_excess_source_record_ids"], 0)

        duplicated = curated.withColumn(SOURCE_RECORD_ID_COLUMN, F.lit("duplicate"))
        with self.assertRaisesRegex(RuntimeError, "duplicate_excess=1"):
            collect_quality_metrics(source, duplicated)

    def test_missing_source_file_provenance_produces_identity_validation_failure(self):
        for missing_path in (None, ""):
            with self.subTest(source_path=missing_path):
                curated = transform_flights(
                    self.spark.createDataFrame(
                        [flight(_source_file_path=missing_path)],
                        schema=SOURCE_SCHEMA,
                    )
                )
                with self.assertRaisesRegex(RuntimeError, "null=1"):
                    validate_source_record_ids(curated)

    def test_source_record_id_requires_source_file_provenance(self):
        source_without_path = self.spark.createDataFrame(
            [tuple(row[: len(EXPECTED_SOURCE_SCHEMA)]) for row in [flight()]],
            schema=StructType(SOURCE_SCHEMA.fields[:-1]),
        )
        with self.assertRaisesRegex(ValueError, "_source_file_path"):
            add_source_record_id(source_without_path)

    def test_local_csv_input_file_name_provides_identity_provenance(self):
        with TemporaryDirectory(prefix="flight-delay-source-csv-") as temp_dir:
            csv_path = Path(temp_dir) / "flights.csv"
            with csv_path.open("w", newline="", encoding="utf-8") as stream:
                writer = csv.writer(stream)
                writer.writerow([name for name, _ in EXPECTED_SOURCE_SCHEMA])
                writer.writerow(flight()[:-1])
                writer.writerow(flight()[:-1])

            raw_schema = StructType(SOURCE_SCHEMA.fields[:-1])
            source = (
                self.spark.read.option("header", "true")
                .schema(raw_schema)
                .csv(csv_path.as_uri())
                .withColumn(SOURCE_PATH_COLUMN, F.input_file_name())
            )
            curated = transform_flights(source)
            identity = validate_source_record_ids(curated)

            self.assertEqual(identity["rows"], 2)
            self.assertEqual(identity["distinct_ids"], 2)
            self.assertEqual(curated.count(), 2)
            self.assertTrue(
                all(
                    row[SOURCE_RECORD_ID_COLUMN].startswith("srcv1:")
                    for row in curated.select(SOURCE_RECORD_ID_COLUMN).collect()
                )
            )

    def test_existing_output_target_is_refused_without_overwrite(self):
        curated = self.transform(flight())
        with TemporaryDirectory(prefix="flight-delay-target-guard-") as temp_dir:
            target = Path(temp_dir) / "existing-output"
            target.mkdir()
            sentinel = target / "preserve.txt"
            sentinel.write_text("keep this content", encoding="utf-8")

            with self.assertRaisesRegex(FileExistsError, "refusing to overwrite"):
                write_curated_data(
                    curated,
                    target.as_uri(),
                    write_authorized=True,
                )

            self.assertEqual(sentinel.read_text(encoding="utf-8"), "keep this content")

    def test_local_parquet_partition_columns_are_airline_then_month(self):
        curated = self.transform(
            flight(airline="AA", month=6),
            flight(airline="WN", month=7),
        )
        with TemporaryDirectory(prefix="flight-delay-partition-test-") as temp_dir:
            target = Path(temp_dir) / "partitioned"
            target_uri = target.as_uri()
            write_curated_data(
                curated,
                target_uri,
                write_authorized=True,
            )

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
            self.assertEqual(
                read_back.schema[SOURCE_RECORD_ID_COLUMN].dataType.simpleString(),
                "string",
            )
            read_back_metrics = validate_source_record_ids(read_back)
            self.assertEqual(read_back_metrics["duplicate_excess_ids"], 0)


if __name__ == "__main__":
    unittest.main()
