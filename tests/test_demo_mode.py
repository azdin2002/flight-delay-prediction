"""Tests for the demo-mode options and the shared templated flights DDL."""

import io
import unittest
from contextlib import redirect_stdout
from types import SimpleNamespace
from unittest.mock import Mock, patch

from jobs.analytics import build_kpis as kpis
from jobs.common.ddl_flights import (
    flights_view_create_sql,
    qualified,
    raw_flights_create_sql,
)
from jobs.etl import transform_flights as etl
from jobs.etl.transform_flights import EXPECTED_SOURCE_COUNT, parse_arguments

PROD_RAW_LOCATION = "hdfs://namenode:9000/flight-delay/raw/flights"
DEMO_RAW_LOCATION = "hdfs://namenode:9000/flight-delay/demo/raw/flights"
DEMO_ROWS = 250_144


class TemplatedDdlTests(unittest.TestCase):
    def test_qualified_leaves_already_qualified_names_untouched(self):
        self.assertEqual(qualified("flight_delay", "flights"), "flight_delay.flights")
        self.assertEqual(qualified("flight_delay", "flight_delay.flights"), "flight_delay.flights")

    def test_production_ddl_is_unchanged_by_templating(self):
        raw = raw_flights_create_sql("flight_delay", "raw_flights", PROD_RAW_LOCATION)
        view = flights_view_create_sql("flight_delay", "flights", "raw_flights")
        self.assertIn("CREATE EXTERNAL TABLE IF NOT EXISTS flight_delay.raw_flights", raw)
        self.assertIn(f"LOCATION '{PROD_RAW_LOCATION}'", raw)
        self.assertIn("'skip.header.line.count' = '1'", raw)
        self.assertIn("CREATE OR REPLACE VIEW flight_delay.flights", view)
        self.assertIn("FROM flight_delay.raw_flights", view)
        self.assertIn("WHERE UPPER(year) <> 'YEAR'", view)

    def test_demo_ddl_is_generated_by_the_same_template(self):
        prod_raw = raw_flights_create_sql("flight_delay", "raw_flights", PROD_RAW_LOCATION)
        demo_raw = raw_flights_create_sql(
            "flight_delay_demo", "raw_flights_demo", DEMO_RAW_LOCATION
        )
        prod_view = flights_view_create_sql("flight_delay", "flights", "raw_flights")
        demo_view = flights_view_create_sql(
            "flight_delay_demo", "flights_demo", "raw_flights_demo"
        )
        self.assertEqual(
            demo_raw,
            prod_raw.replace("flight_delay.raw_flights", "flight_delay_demo.raw_flights_demo")
                    .replace(PROD_RAW_LOCATION, DEMO_RAW_LOCATION),
        )
        self.assertEqual(
            demo_view,
            prod_view.replace("flight_delay.flights", "flight_delay_demo.flights_demo")
                     .replace("flight_delay.raw_flights", "flight_delay_demo.raw_flights_demo"),
        )
        self.assertIn("CREATE EXTERNAL TABLE IF NOT EXISTS flight_delay_demo.raw_flights_demo", demo_raw)
        self.assertIn("FROM flight_delay_demo.raw_flights_demo", demo_view)


class EtlDemoOptionTests(unittest.TestCase):
    def test_defaults_keep_production_names_and_count(self):
        args = parse_arguments(["--dry-run"])
        self.assertEqual(args.database, "flight_delay")
        self.assertEqual(args.source_table, "flights")
        self.assertEqual(args.expected_rows, EXPECTED_SOURCE_COUNT)

    def test_demo_options_resolve_to_demo_names_and_count(self):
        args = parse_arguments([
            "--dry-run",
            "--database", "flight_delay_demo",
            "--source-table", "flights_demo",
            "--expected-rows", str(DEMO_ROWS),
        ])
        self.assertEqual(args.database, "flight_delay_demo")
        self.assertEqual(args.source_table, "flights_demo")
        self.assertEqual(args.expected_rows, DEMO_ROWS)

    @staticmethod
    def _fake_spark(databases, tables):
        spark = Mock()
        spark.sparkContext._jsc.hadoopConfiguration().get.return_value = (
            "thrift://hive-metastore:9083"
        )

        def fake_sql(query):
            result = Mock()
            if query == "SHOW DATABASES":
                result.collect.return_value = [(name,) for name in databases]
            elif query.startswith("SHOW TABLES IN "):
                result.collect.return_value = [
                    SimpleNamespace(tableName=name) for name in tables
                ]
            else:
                result.collect.return_value = []
            return result

        spark.sql.side_effect = fake_sql
        return spark

    def test_verify_remote_source_uses_production_default(self):
        spark = self._fake_spark(["flight_delay"], ["flights"])
        with patch.object(etl, "validate_source_schema"):
            etl.verify_remote_source(spark)
        spark.table.assert_called_once_with("flight_delay.flights")

    def test_verify_remote_source_uses_demo_database_and_view(self):
        spark = self._fake_spark(["flight_delay_demo"], ["flights_demo"])
        with patch.object(etl, "validate_source_schema"):
            etl.verify_remote_source(spark, "flight_delay_demo", "flights_demo")
        spark.table.assert_called_once_with("flight_delay_demo.flights_demo")
        spark.sql.assert_any_call("SHOW TABLES IN flight_delay_demo")

    def test_expected_rows_override_is_reported_by_source_count_guard(self):
        output = io.StringIO()
        with redirect_stdout(output):
            etl.validate_source_count(DEMO_ROWS, DEMO_ROWS)
        self.assertIn("expected=250,144", output.getvalue())
        self.assertIn("PASS", output.getvalue())


class KpiDemoOptionTests(unittest.TestCase):
    def test_production_configuration_defaults(self):
        self.assertTrue(kpis.is_production_configuration())

    def test_demo_configuration_relaxes_strict_checks(self):
        self.assertFalse(kpis.is_production_configuration(
            database="flight_delay_demo",
            source_table="curated_flights_demo",
            reference_database="flight_delay",
            expected_rows=DEMO_ROWS,
        ))
        self.assertFalse(kpis.is_production_configuration(expected_rows=1))
        self.assertFalse(kpis.is_production_configuration(reference_database="flight_delay_demo"))

    def test_run_uses_demo_source_and_readonly_production_references(self):
        spark = Mock()
        source = Mock()
        source.count.return_value = DEMO_ROWS
        spark.table.return_value.select.return_value.persist.return_value = source
        with (
            patch.object(kpis, "_require_schema"),
            patch.object(kpis, "_run_outputs") as run_outputs,
        ):
            kpis.run(
                spark,
                "hdfs://namenode:9000/flight-delay/demo/analytics",
                ["kpi_airline"],
                False,
                database="flight_delay_demo",
                source_table="curated_flights_demo",
                reference_database="flight_delay",
                expected_rows=DEMO_ROWS,
                strict=False,
            )
        spark.table.assert_called_once_with("flight_delay_demo.curated_flights_demo")
        kwargs = run_outputs.call_args.kwargs
        self.assertEqual(kwargs["reference_database"], "flight_delay")
        self.assertFalse(kwargs["strict"])

    def test_run_defaults_keep_production_source_and_strict_mode(self):
        spark = Mock()
        source = Mock()
        source.count.return_value = EXPECTED_SOURCE_COUNT
        spark.table.return_value.select.return_value.persist.return_value = source
        with (
            patch.object(kpis, "_require_schema"),
            patch.object(kpis, "_run_outputs") as run_outputs,
        ):
            kpis.run(spark, kpis.DEFAULT_BASE, ["kpi_airline"], False)
        spark.table.assert_called_once_with("flight_delay.curated_flights")
        kwargs = run_outputs.call_args.kwargs
        self.assertEqual(kwargs["reference_database"], "flight_delay")
        self.assertTrue(kwargs["strict"])


if __name__ == "__main__":
    unittest.main()
