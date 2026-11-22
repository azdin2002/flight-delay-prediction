"""Safety checks for Hive diagnostics and migration command controls."""

import io
import unittest
from contextlib import redirect_stdout
from unittest.mock import patch

from scripts.diagnose_metastore import (
    sanitize_jdbc_url,
    sanitize_metastore_uri,
)
from scripts.migrate_hive_metastore import (
    RAW_TABLE_NAMES,
    main,
    run_migration,
)


class JdbcRedactionTests(unittest.TestCase):
    def test_jdbc_credentials_and_connection_parameters_are_redacted(self):
        jdbc_url = (
            "jdbc:postgresql://user_name:password123@db.internal:5432/"
            "hive_metastore?user=other_user&password=other_secret&token=abc"
        )

        sanitized = sanitize_jdbc_url(jdbc_url)

        self.assertEqual(sanitized, "jdbc:postgresql:<REDACTED>")
        for sensitive_value in (
            "user_name",
            "password123",
            "db.internal",
            "5432",
            "hive_metastore",
            "other_secret",
            "abc",
        ):
            self.assertNotIn(sensitive_value, sanitized)

    def test_uncertain_jdbc_values_are_fully_redacted(self):
        self.assertEqual(sanitize_jdbc_url("not a JDBC URL"), "<REDACTED>")
        self.assertEqual(sanitize_jdbc_url(None), "<REDACTED>")

    def test_metastore_uri_keeps_only_safe_thrift_endpoint(self):
        self.assertEqual(
            sanitize_metastore_uri("thrift://hive-metastore:9083"),
            "thrift://hive-metastore:9083",
        )
        self.assertEqual(
            sanitize_metastore_uri(
                "thrift://user:secret@hive-metastore:9083?token=private"
            ),
            "thrift://hive-metastore:9083",
        )
        self.assertEqual(sanitize_metastore_uri("unexpected"), "<REDACTED>")


class MigrationCommandSafetyTests(unittest.TestCase):
    def test_default_invocation_only_prints_plan_and_does_not_connect_or_execute(
        self,
    ):
        output = io.StringIO()
        with (
            patch("scripts.migrate_hive_metastore.run_migration") as migration,
            patch("scripts.migrate_hive_metastore.SparkSession") as spark_session,
            redirect_stdout(output),
        ):
            result = main([])

        self.assertEqual(result, 0)
        migration.assert_not_called()
        spark_session.builder.getOrCreate.assert_not_called()
        self.assertNotIn("WARNING: --apply", output.getvalue())
        self.assertIn(
            "No Metastore connection opened; no SQL executed.",
            output.getvalue(),
        )
        for table_name in RAW_TABLE_NAMES:
            self.assertIn(table_name, output.getvalue())
        self.assertIn("CREATE OR REPLACE VIEW", output.getvalue())
        self.assertIn("airlines=14", output.getvalue())
        self.assertIn("flights=5819079", output.getvalue())

    def test_migration_runner_refuses_to_connect_without_explicit_apply(self):
        with patch("scripts.migrate_hive_metastore.SparkSession") as spark_session:
            with self.assertRaisesRegex(RuntimeError, "explicit apply=True"):
                run_migration()

        spark_session.builder.getOrCreate.assert_not_called()


if __name__ == "__main__":
    unittest.main()
