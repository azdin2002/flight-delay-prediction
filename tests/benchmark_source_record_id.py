"""Synthetic local Spark benchmark for source_record_id and ETL costs.

Run only in a disposable Spark client, for example:

    python3 tests/benchmark_source_record_id.py --sizes 10000 100000 500000

An optional ``--legacy-etl`` argument points to the pre-ID ETL implementation
for a same-input transform baseline. This program uses generated rows and
temporary local Parquet output only.
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import time
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession, Window, functions as F
from pyspark.storagelevel import StorageLevel

from jobs.etl.transform_flights import (
    EXPECTED_SOURCE_SCHEMA,
    SOURCE_PATH_COLUMN,
    SOURCE_RECORD_ID_COLUMN,
    collect_quality_metrics,
    transform_flights,
    validate_source_record_ids,
    write_curated_data,
)


SOURCE_URI = "file:///synthetic/benchmark/flights.csv"


def _synthetic_source(spark: SparkSession, row_count: int):
    raw = spark.range(row_count, numPartitions=4).withColumn(
        "_key",
        F.when(F.col("id") % 20 == 19, F.col("id") - 1).otherwise(F.col("id")),
    )
    key = F.col("_key")
    airlines = F.array(F.lit("AA"), F.lit("DL"), F.lit("WN"))
    airports = F.array(
        F.lit("JFK"), F.lit("LAX"), F.lit("ORD"), F.lit("ATL"), F.lit("SFO")
    )
    hour = key % 24
    minute = key % 60
    values = {
        "year": F.lit(2015).cast("int"),
        "month": (key % 10 + 1).cast("int"),
        "day": (key % 28 + 1).cast("int"),
        "day_of_week": (key % 7 + 1).cast("int"),
        "airline": F.element_at(airlines, (key % 3 + 1).cast("int")),
        "flight_number": (key % 99999 + 1).cast("int"),
        "tail_number": F.concat(F.lit("N"), F.lpad((key % 99999).cast("string"), 5, "0")),
        "origin_airport": F.element_at(airports, (key % 5 + 1).cast("int")),
        "destination_airport": F.element_at(airports, ((key + 1) % 5 + 1).cast("int")),
        "scheduled_departure": (hour * 100 + minute).cast("int"),
        "departure_time": F.when(key % 7 == 0, F.lit(None).cast("int"))
        .otherwise((hour * 100 + minute).cast("int")),
        "departure_delay": (key % 61 - 10).cast("int"),
        "taxi_out": (key % 35).cast("int"),
        "wheels_off": (hour * 100 + minute + 10).cast("int"),
        "scheduled_time": F.lit(180).cast("int"),
        "elapsed_time": F.lit(175).cast("int"),
        "air_time": F.lit(150).cast("int"),
        "distance": (key % 2500 + 100).cast("int"),
        "wheels_on": F.lit(1200).cast("int"),
        "taxi_in": F.lit(8).cast("int"),
        "scheduled_arrival": F.lit(1210).cast("int"),
        "arrival_time": F.lit(1205).cast("int"),
        "arrival_delay": (key % 81 - 20).cast("int"),
        "diverted": F.when(key % 101 == 0, F.lit(1)).otherwise(F.lit(0)).cast("int"),
        "cancelled": F.lit(0).cast("int"),
        "cancellation_reason": F.lit(None).cast("string"),
        "air_system_delay": F.when(key % 9 == 0, F.lit(None).cast("int"))
        .otherwise(F.lit(0).cast("int")),
        "security_delay": F.lit(None).cast("int"),
        "airline_delay": F.lit(None).cast("int"),
        "late_aircraft_delay": F.lit(None).cast("int"),
        "weather_delay": F.lit(None).cast("int"),
    }
    return raw.select(
        *[values[name].alias(name) for name, _ in EXPECTED_SOURCE_SCHEMA],
        F.lit(SOURCE_URI).alias(SOURCE_PATH_COLUMN),
    )


def _load_legacy_etl(path: str | None):
    if path is None:
        return None
    spec = importlib.util.spec_from_file_location("legacy_transform_flights", path)
    if spec is None or spec.loader is None:
        raise ValueError(f"cannot load legacy ETL module at {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _legacy_result(module, source, column_names):
    legacy_source = source.select(*column_names)
    legacy = module.transform_flights(legacy_source)
    started = time.perf_counter()
    metrics = module.collect_quality_metrics(legacy_source, legacy)
    elapsed = time.perf_counter() - started
    return legacy, elapsed, metrics


def benchmark_size(
    spark: SparkSession,
    row_count: int,
    legacy_module=None,
) -> dict:
    source = _synthetic_source(spark, row_count).persist(StorageLevel.MEMORY_AND_DISK)
    if source.count() != row_count:
        raise AssertionError("synthetic input count differs from requested benchmark size")
    source_columns = [name for name, _ in EXPECTED_SOURCE_SCHEMA]
    source_partitions = source.rdd.getNumPartitions()

    canonical = F.to_json(
        F.struct(*[F.col(name) for name in source_columns]),
        options={"ignoreNullFields": "false"},
    )
    fingerprint = F.sha2(
        F.concat(F.col(SOURCE_PATH_COLUMN), F.lit("\u001f"), canonical), 256
    )
    hashed = source.withColumn("_source_record_fingerprint", fingerprint).persist(
        StorageLevel.MEMORY_AND_DISK
    )
    started = time.perf_counter()
    hash_stats = hashed.agg(
        F.count(F.lit(1)).alias("rows"),
        F.countDistinct("_source_record_fingerprint").alias("row_groups"),
        F.sum(F.length("_source_record_fingerprint")).alias("hash_chars"),
    ).first()
    hash_seconds = time.perf_counter() - started

    duplicate_window = Window.partitionBy(
        SOURCE_PATH_COLUMN, "_source_record_fingerprint"
    ).orderBy(F.col("_source_record_fingerprint"))
    identified = (
        hashed.withColumn("_ordinal", F.row_number().over(duplicate_window))
        .withColumn(
            SOURCE_RECORD_ID_COLUMN,
            F.concat_ws(
                ":",
                F.lit("srcv1"),
                F.col("_source_record_fingerprint"),
                F.col("_ordinal").cast("string"),
            ),
        )
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    started = time.perf_counter()
    id_stats = identified.agg(
        F.count(F.lit(1)).alias("rows"),
        F.countDistinct(SOURCE_RECORD_ID_COLUMN).alias("distinct_ids"),
        F.sum(F.length(SOURCE_RECORD_ID_COLUMN)).alias("id_chars"),
    ).first()
    window_seconds = time.perf_counter() - started
    if int(id_stats["rows"]) != row_count or int(id_stats["distinct_ids"]) != row_count:
        raise AssertionError("synthetic identity benchmark produced missing or duplicate IDs")
    window_partitions = identified.rdd.getNumPartitions()
    identified.unpersist()
    hashed.unpersist()

    curated = transform_flights(source)
    started = time.perf_counter()
    quality = collect_quality_metrics(source, curated)
    etl_seconds = time.perf_counter() - started
    if int(quality["output_row_count"]) != row_count:
        raise AssertionError("ETL row count differs from generated input count")

    write_seconds = None
    readback = None
    with TemporaryDirectory(prefix=f"flight-delay-id-bench-{row_count}-") as temp_dir:
        parquet_path = str(Path(temp_dir) / "curated")
        started = time.perf_counter()
        write_curated_data(
            curated,
            Path(parquet_path).as_uri(),
            shuffle_partitions=8,
            write_authorized=True,
        )
        write_seconds = time.perf_counter() - started
        restored = spark.read.parquet(Path(parquet_path).as_uri())
        restored_stats = validate_source_record_ids(restored)
        readback = {
            "rows": restored_stats["rows"],
            "distinct_ids": restored_stats["distinct_ids"],
            "schema_type": restored.schema[SOURCE_RECORD_ID_COLUMN].dataType.simpleString(),
        }
    legacy_seconds = None
    legacy_output_rows = None
    legacy_eligible_rows = None
    if legacy_module is not None:
        legacy, legacy_seconds, legacy_stats = _legacy_result(
            legacy_module, source, source_columns
        )
        legacy_output_rows = int(legacy_stats["output_row_count"])
        legacy_eligible_rows = int(legacy_stats["ml_eligible_count"] or 0)
        if legacy_output_rows != int(quality["output_row_count"]):
            raise AssertionError("legacy and ID ETL output row counts differ")
        if legacy_eligible_rows != int(quality["ml_eligible_count"] or 0):
            raise AssertionError("legacy and ID ETL eligibility counts differ")
        if row_count <= 10_000:
            current_business = curated.select(*legacy.columns)
            if (
                current_business.exceptAll(legacy).limit(1).count()
                or legacy.exceptAll(current_business).limit(1).count()
            ):
                raise AssertionError("legacy and ID ETL business outputs differ")
        legacy.unpersist()
    source.unpersist()

    return {
        "rows": row_count,
        "source_partitions": source_partitions,
        "identity_window_partitions": window_partitions,
        "duplicate_excess_rows": row_count - int(hash_stats["row_groups"]),
        "hash_generation_seconds": round(hash_seconds, 3),
        "duplicate_window_seconds": round(window_seconds, 3),
        "etl_transform_and_materialization_seconds": round(etl_seconds, 3),
        "parquet_write_seconds": round(write_seconds, 3),
        "etl_plus_parquet_seconds": round(etl_seconds + write_seconds, 3),
        "eligible_rows": int(quality["ml_eligible_count"] or 0),
        "output_rows": int(quality["output_row_count"]),
        "distinct_ids": int(quality["distinct_source_record_ids"]),
        "parquet_readback": readback,
        "legacy_transform_and_materialization_seconds": (
            round(legacy_seconds, 3) if legacy_seconds is not None else None
        ),
        "legacy_output_rows": legacy_output_rows,
        "legacy_eligible_rows": legacy_eligible_rows,
        "container_memory_peak_bytes": (
            int(Path("/sys/fs/cgroup/memory.peak").read_text().strip())
            if Path("/sys/fs/cgroup/memory.peak").exists()
            else None
        ),
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sizes", type=int, nargs="+", default=[10_000, 100_000, 500_000])
    parser.add_argument("--legacy-etl")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    if any(size <= 0 for size in args.sizes):
        raise ValueError("benchmark row counts must be positive")
    legacy_module = _load_legacy_etl(args.legacy_etl)
    with TemporaryDirectory(prefix="flight-delay-benchmark-spark-") as scratch:
        spark = (
            SparkSession.builder.master("local[2]")
            .appName("FlightDelaySourceIdentityBenchmark")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "8")
            .config("spark.local.dir", scratch)
            .config("spark.sql.warehouse.dir", (Path(scratch) / "warehouse").as_uri())
            .config("spark.sql.catalogImplementation", "in-memory")
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("ERROR")
        try:
            for size in args.sizes:
                print(
                    "BENCHMARK_RESULT="
                    + json.dumps(benchmark_size(spark, size, legacy_module), sort_keys=True),
                    flush=True,
                )
                spark.catalog.clearCache()
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
