#!/usr/bin/env python3
"""Validate and curate the restored Flight Delay Hive view."""

from __future__ import annotations

import argparse
from functools import reduce
from typing import Any

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession, functions as F


SOURCE_TABLE = "flight_delay.flights"
EXPECTED_SOURCE_COUNT = 5_819_079
OUTPUT_PATH = (
    "hdfs://namenode:9000/flight-delay/processed/flights_partitioned/"
)
PARTITION_COLUMNS = ("airline", "month")

EXPECTED_SOURCE_SCHEMA = (
    ("year", "int"),
    ("month", "int"),
    ("day", "int"),
    ("day_of_week", "int"),
    ("airline", "string"),
    ("flight_number", "int"),
    ("tail_number", "string"),
    ("origin_airport", "string"),
    ("destination_airport", "string"),
    ("scheduled_departure", "int"),
    ("departure_time", "int"),
    ("departure_delay", "int"),
    ("taxi_out", "int"),
    ("wheels_off", "int"),
    ("scheduled_time", "int"),
    ("elapsed_time", "int"),
    ("air_time", "int"),
    ("distance", "int"),
    ("wheels_on", "int"),
    ("taxi_in", "int"),
    ("scheduled_arrival", "int"),
    ("arrival_time", "int"),
    ("arrival_delay", "int"),
    ("diverted", "int"),
    ("cancelled", "int"),
    ("cancellation_reason", "string"),
    ("air_system_delay", "int"),
    ("security_delay", "int"),
    ("airline_delay", "int"),
    ("late_aircraft_delay", "int"),
    ("weather_delay", "int"),
)

NUMERIC_SOURCE_COLUMNS = tuple(
    name for name, data_type in EXPECTED_SOURCE_SCHEMA if data_type == "int"
)

# This allowlist is the only set of columns exposed to an ML feature pipeline.
# Outcome and post-departure fields remain in curated data for retrospective use.
ML_FEATURE_COLUMNS = (
    "airline",
    "origin_airport",
    "destination_airport",
    "month",
    "day",
    "day_of_week",
    "scheduled_hour",
    "scheduled_minute",
    "distance",
)
ML_LABEL_COLUMN = "is_delayed"
NORMALIZED_STRING_COLUMNS = (
    "airline",
    "tail_number",
    "origin_airport",
    "destination_airport",
    "cancellation_reason",
)


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Validate and transform flight_delay.flights."
    )
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument(
        "--dry-run",
        action="store_true",
        help="Run source checks and transformations without writing data.",
    )
    mode.add_argument(
        "--write",
        action="store_true",
        help="Write Parquet to the configured path; never overwrites a target.",
    )
    return parser.parse_args()


def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder
        .appName("FlightDelayETL")
        .enableHiveSupport()
        .getOrCreate()
    )


def _expected_schema_text() -> list[tuple[str, str]]:
    return list(EXPECTED_SOURCE_SCHEMA)


def validate_source_schema(source: DataFrame) -> None:
    """Fail unless the source has the expected ordered names and types."""
    actual_schema = [
        (field.name.lower(), field.dataType.simpleString().lower())
        for field in source.schema.fields
    ]
    expected_schema = _expected_schema_text()
    if actual_schema != expected_schema:
        print(f"Expected source schema: {expected_schema}", flush=True)
        print(f"Actual source schema:   {actual_schema}", flush=True)
        raise RuntimeError(f"Source schema mismatch for {SOURCE_TABLE}.")

    print(
        f"Source schema: PASS ({len(actual_schema)} columns, ordered names and types match)",
        flush=True,
    )


def validate_source_count(
    actual_count: int, expected_count: int = EXPECTED_SOURCE_COUNT
) -> None:
    """Report and reject a source count that differs from the expected count."""
    count_matches = actual_count == expected_count
    print(
        f"Source row count: expected={expected_count:,}, "
        f"actual={actual_count:,} "
        f"[{ 'PASS' if count_matches else 'MISMATCH' }]",
        flush=True,
    )
    if not count_matches:
        raise RuntimeError(
            "Source count mismatch; refusing to transform or write data."
        )


def verify_remote_source(spark: SparkSession) -> DataFrame:
    """Check the active remote catalog, source object, schema, and row count."""
    metastore_uri = spark.sparkContext._jsc.hadoopConfiguration().get(
        "hive.metastore.uris"
    )
    print(f"Active Hive Metastore URI: {metastore_uri}", flush=True)
    if metastore_uri != "thrift://hive-metastore:9083":
        raise RuntimeError(
            "Expected the remote Hive Metastore at "
            "thrift://hive-metastore:9083; refusing to continue."
        )

    databases = {row[0] for row in spark.sql("SHOW DATABASES").collect()}
    if "flight_delay" not in databases:
        raise RuntimeError(
            "Database flight_delay is absent from the remote Metastore."
        )

    tables = {
        row.tableName.lower()
        for row in spark.sql("SHOW TABLES IN flight_delay").collect()
    }
    if "flights" not in tables:
        raise RuntimeError(
            f"Source {SOURCE_TABLE} is absent from the remote Metastore."
        )

    source = spark.table(SOURCE_TABLE)
    validate_source_schema(source)
    return source


def _valid_hhmm(column: F.Column) -> F.Column:
    return (
        column.isNotNull()
        & (column >= 0)
        & (column <= 2359)
        & ((column % 100) <= 59)
    )


def _invalid_numeric_conditions() -> dict[str, F.Column]:
    c = F.col
    invalid: dict[str, F.Column] = {
        "year": c("year").isNotNull() & (c("year") != 2015),
        "month": c("month").isNotNull()
        & (~c("month").between(1, 12)),
        "day": c("day").isNotNull() & (~c("day").between(1, 31)),
        "day_of_week": c("day_of_week").isNotNull()
        & (~c("day_of_week").between(1, 7)),
        "flight_number": c("flight_number").isNotNull()
        & (c("flight_number") <= 0),
        "scheduled_departure": c("scheduled_departure").isNotNull()
        & (~_valid_hhmm(c("scheduled_departure"))),
        "diverted": c("diverted").isNotNull()
        & (~c("diverted").isin(0, 1)),
        "cancelled": c("cancelled").isNotNull()
        & (~c("cancelled").isin(0, 1)),
        "distance": c("distance").isNotNull() & (c("distance") <= 0),
    }

    for name in (
        "departure_time",
        "wheels_off",
        "wheels_on",
        "scheduled_arrival",
        "arrival_time",
    ):
        invalid[name] = c(name).isNotNull() & (~_valid_hhmm(c(name)))

    for name in (
        "taxi_out",
        "scheduled_time",
        "elapsed_time",
        "air_time",
        "taxi_in",
        "air_system_delay",
        "security_delay",
        "airline_delay",
        "late_aircraft_delay",
        "weather_delay",
    ):
        invalid[name] = c(name).isNotNull() & (c(name) < 0)

    return invalid


def transform_flights(source: DataFrame) -> DataFrame:
    """Add curated features and row-level quality/eligibility indicators.

    No rows are filtered. Null numeric values from TRY_CAST in the Hive view
    remain null and are surfaced by quality indicators and metrics.
    """
    normalized = source
    for name in NORMALIZED_STRING_COLUMNS:
        value = F.trim(F.col(name))
        normalized = normalized.withColumn(
            name,
            F.when(value.isNull() | (value == ""), F.lit(None).cast("string"))
            .otherwise(value),
        )

    invalid_conditions = _invalid_numeric_conditions()
    invalid_names = F.array(
        *[
            F.when(condition, F.lit(name))
            for name, condition in invalid_conditions.items()
        ]
    )
    normalized = normalized.withColumn(
        "invalid_numeric_fields",
        F.filter(invalid_names, lambda value: value.isNotNull()),
    ).withColumn(
        "invalid_numeric_field_count",
        F.size(F.col("invalid_numeric_fields")),
    ).withColumn(
        "has_invalid_numeric_fields",
        F.size(F.col("invalid_numeric_fields")) > 0,
    )

    # Keep invalid rows, but null out invalid numeric values and retain the
    # affected field names in invalid_numeric_fields for auditability.
    for name in invalid_conditions:
        normalized = normalized.withColumn(
            name,
            F.when(
                F.array_contains(F.col("invalid_numeric_fields"), name),
                F.lit(None).cast("int"),
            ).otherwise(F.col(name)),
        )

    date_expression = F.expr(
        """TRY_CAST(
            CONCAT(
                CAST(year AS STRING), '-',
                LPAD(CAST(month AS STRING), 2, '0'), '-',
                LPAD(CAST(day AS STRING), 2, '0')
            ) AS DATE
        )"""
    )
    transformed = normalized.withColumn("flight_date", date_expression)

    valid_date = (
        F.col("flight_date").isNotNull()
        & (F.col("year") == 2015)
    )
    valid_scheduled_time = _valid_hhmm(F.col("scheduled_departure"))

    transformed = (
        transformed
        .withColumn("is_valid_flight_date", valid_date)
        .withColumn("is_valid_scheduled_time", valid_scheduled_time)
        .withColumn(
            "scheduled_hour",
            F.when(
                valid_scheduled_time,
                F.floor(F.col("scheduled_departure") / 100).cast("int"),
            ).otherwise(F.lit(None).cast("int")),
        )
        .withColumn(
            "scheduled_minute",
            F.when(
                valid_scheduled_time,
                (F.col("scheduled_departure") % 100).cast("int"),
            ).otherwise(F.lit(None).cast("int")),
        )
        .withColumn(
            "has_valid_arrival_delay", F.col("arrival_delay").isNotNull()
        )
    )

    cancellation_status_known = F.col("cancelled").isin(0, 1)
    not_cancelled = F.col("cancelled") == 0
    delay_rate_eligible = (
        not_cancelled & F.col("has_valid_arrival_delay")
    )
    delay_rate_eligible = F.coalesce(delay_rate_eligible, F.lit(False))

    transformed = transformed.withColumn(
        "is_delay_rate_eligible", delay_rate_eligible
    ).withColumn(
        "is_delayed",
        F.when(
            F.col("cancelled").isNull()
            | (~cancellation_status_known)
            | (F.col("cancelled") == 1)
            | (~F.col("has_valid_arrival_delay")),
            F.lit(None).cast("int"),
        )
        .when(F.col("arrival_delay") > 15, F.lit(1))
        .otherwise(F.lit(0)),
    )

    required_string_features = (
        "airline",
        "origin_airport",
        "destination_airport",
    )
    valid_string_features = [
        F.col(name).isNotNull() & (F.length(F.trim(F.col(name))) > 0)
        for name in required_string_features
    ]
    valid_ml_predictors = (
        reduce(lambda left, right: left & right, valid_string_features)
        & F.col("month").between(1, 12)
        & F.col("day").between(1, 31)
        & F.col("day_of_week").between(1, 7)
        & valid_date
        & valid_scheduled_time
        & F.col("distance").isNotNull()
        & (F.col("distance") > 0)
    )
    valid_ml_predictors = F.coalesce(valid_ml_predictors, F.lit(False))
    ml_eligibility = (
        delay_rate_eligible
        & (F.col("diverted") == 0)
        & valid_ml_predictors
    )
    transformed = transformed.withColumn(
        "is_valid_ml_predictors", valid_ml_predictors
    ).withColumn(
        "is_ml_eligible",
        F.coalesce(ml_eligibility, F.lit(False)),
    )

    return transformed


def select_ml_training_data(curated: DataFrame) -> DataFrame:
    """Return only eligible rows and the explicit pre-departure feature set."""
    return curated.filter(F.col("is_ml_eligible")).select(
        *ML_FEATURE_COLUMNS, ML_LABEL_COLUMN
    )


def _count_where(condition: F.Column, alias: str) -> F.Column:
    return F.sum(F.when(condition, 1).otherwise(0)).cast("long").alias(alias)


def count_exact_duplicate_excess_rows(source: DataFrame) -> int:
    """Count exact duplicate rows beyond the first copy of each row."""
    duplicates = (
        source.groupBy(*source.columns)
        .count()
        .filter(F.col("count") > 1)
        .agg(F.sum(F.col("count") - 1).alias("duplicate_excess_rows"))
        .first()[0]
    )
    return int(duplicates or 0)


def collect_quality_metrics(
    source: DataFrame, curated: DataFrame, duplicate_count: int
) -> dict[str, Any]:
    expressions: list[F.Column] = [
        F.count(F.lit(1)).cast("long").alias("output_row_count"),
        _count_where(~F.col("is_valid_flight_date"), "invalid_date_count"),
        _count_where(
            ~F.col("is_valid_scheduled_time"), "invalid_scheduled_time_count"
        ),
        _count_where(F.col("cancelled") == 1, "cancelled_count"),
        _count_where(F.col("diverted") == 1, "diverted_count"),
        _count_where(
            ~F.col("has_valid_arrival_delay"), "missing_arrival_delay_count"
        ),
        _count_where(
            F.col("is_delay_rate_eligible"), "delay_rate_eligible_count"
        ),
        _count_where(F.col("is_ml_eligible"), "ml_eligible_count"),
        _count_where(F.col("is_delayed") == 1, "delayed_count"),
        _count_where(F.col("is_delayed") == 0, "non_delayed_count"),
        F.sum("invalid_numeric_field_count")
        .cast("long")
        .alias("invalid_numeric_field_total"),
    ]

    for name, condition in _invalid_numeric_conditions().items():
        expressions.append(
            _count_where(
                F.array_contains(F.col("invalid_numeric_fields"), name),
                f"invalid_{name}_count",
            )
        )

    row = curated.agg(*expressions).first().asDict()
    null_expressions = [
        _count_where(F.col(name).isNull(), f"null_{name}_count")
        for name in NUMERIC_SOURCE_COLUMNS
    ]
    row.update(source.agg(*null_expressions).first().asDict())
    row["duplicate_excess_row_count"] = duplicate_count
    return row


def report_quality_metrics(
    source_row_count: int, metrics: dict[str, Any]
) -> None:
    print("\n===== DATA QUALITY REPORT =====", flush=True)
    print(f"Source row count: {source_row_count:,}", flush=True)
    print(f"Output row count: {metrics['output_row_count']:,}", flush=True)
    print(
        "Exact duplicate excess rows: "
        f"{metrics['duplicate_excess_row_count']:,}",
        flush=True,
    )
    for name in (
        "invalid_date_count",
        "invalid_scheduled_time_count",
        "invalid_numeric_field_total",
        "cancelled_count",
        "diverted_count",
        "missing_arrival_delay_count",
        "delay_rate_eligible_count",
        "ml_eligible_count",
        "delayed_count",
        "non_delayed_count",
    ):
        print(f"{name}: {metrics[name]:,}", flush=True)

    null_counts = {
        name: metrics[f"null_{name}_count"] for name in NUMERIC_SOURCE_COLUMNS
    }
    invalid_counts = {
        name: metrics[f"invalid_{name}_count"]
        for name in _invalid_numeric_conditions()
    }
    print(f"Null numeric field counts: {null_counts}", flush=True)
    print(f"Out-of-domain numeric field counts: {invalid_counts}", flush=True)


def hdfs_path_exists(spark: SparkSession, path: str) -> bool:
    hadoop_path = spark._jvm.org.apache.hadoop.fs.Path(path)
    filesystem = hadoop_path.getFileSystem(
        spark.sparkContext._jsc.hadoopConfiguration()
    )
    return bool(filesystem.exists(hadoop_path))


def write_curated_data(curated: DataFrame, output_path: str = OUTPUT_PATH) -> None:
    """Write Parquet once, refusing to overwrite any existing target."""
    spark = curated.sparkSession
    if hdfs_path_exists(spark, output_path):
        raise FileExistsError(
            f"Output target already exists; refusing to overwrite: {output_path}"
        )
    (
        curated.write
        .format("parquet")
        .mode("errorifexists")
        .partitionBy(*PARTITION_COLUMNS)
        .save(output_path)
    )


def main() -> None:
    args = parse_arguments()
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("ERROR")
    source: DataFrame | None = None

    try:
        target_exists = hdfs_path_exists(spark, OUTPUT_PATH)
        print(f"Output target: {OUTPUT_PATH}", flush=True)
        print(f"Output target exists: {target_exists}", flush=True)
        if args.write and target_exists:
            raise FileExistsError(
                f"Output target already exists; refusing to overwrite: {OUTPUT_PATH}"
            )

        source = verify_remote_source(spark).persist(StorageLevel.MEMORY_AND_DISK)
        source_row_count = source.count()
        validate_source_count(source_row_count)

        curated = transform_flights(source)
        duplicate_count = count_exact_duplicate_excess_rows(source)
        metrics = collect_quality_metrics(source, curated, duplicate_count)
        report_quality_metrics(source_row_count, metrics)

        if metrics["output_row_count"] != source_row_count:
            raise RuntimeError(
                "Transformation did not preserve every source record; "
                "refusing to write data."
            )

        if args.write:
            write_curated_data(curated)
            print("Parquet write completed; Hive table was not registered.", flush=True)
        else:
            print("DRY RUN PASSED. No HDFS output was written.", flush=True)
    finally:
        if source is not None:
            source.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
