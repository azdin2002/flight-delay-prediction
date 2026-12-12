#!/usr/bin/env python3
"""Build five fail-closed Spark KPI datasets from curated_flights.

Default execution validates and reports only. Pass --write to persist Parquet
outputs to the configured HDFS base path; Hive registration is a separate DDL
step documented in sql/analytics/register_kpis.sql.
"""
from __future__ import annotations

import argparse
from collections.abc import Iterable
from urllib.parse import urlsplit

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession, functions as F

from jobs.common.ddl_flights import qualified

SOURCE = "flight_delay.curated_flights"
DEFAULT_BASE = "hdfs://namenode:9000/flight-delay/analytics"
EXPECTED_SOURCE_COUNT = 5_819_079
EXPECTED_POPULATION = {
    "total_flights": 5_819_079,
    "eligible_flights": 5_714_008,
    "delayed_flights": 1_023_498,
    "non_delayed_flights": 4_690_510,
    "cancelled_flights": 89_884,
    "diverted_flights": 15_187,
    "missing_arrival_delay_flights": 105_071,
}
OUTPUTS = ("kpi_airline", "kpi_airport", "kpi_monthly", "kpi_hour", "kpi_causes")
CAUSE_FIELDS = (
    ("carrier_delay", "airline_delay"),
    ("weather_delay", "weather_delay"),
    ("nas_delay", "air_system_delay"),
    ("security_delay", "security_delay"),
    ("late_aircraft_delay", "late_aircraft_delay"),
)
CURATED_TYPES = {
    "airline": "string", "month": "int", "flight_date": "date",
    "origin_airport": "string", "destination_airport": "string",
    "scheduled_hour": "int", "scheduled_departure": "int",
    "arrival_delay": "int", "departure_delay": "int", "cancelled": "int",
    "diverted": "int", "is_delay_rate_eligible": "boolean", "is_delayed": "int",
    "is_valid_scheduled_time": "boolean", "is_valid_flight_date": "boolean",
    "air_system_delay": "int", "weather_delay": "int", "security_delay": "int",
    "airline_delay": "int", "late_aircraft_delay": "int",
}


def rate(numerator: str | F.Column, denominator: str | F.Column) -> F.Column:
    n = F.col(numerator) if isinstance(numerator, str) else numerator
    d = F.col(denominator) if isinstance(denominator, str) else denominator
    return F.when(d > 0, n.cast("double") * 100.0 / d).otherwise(F.lit(None).cast("double"))


def _metrics(dimensions: Iterable[str]) -> list[F.Column]:
    return [
        F.count(F.lit(1)).cast("long").alias("total_flights"),
        F.sum(F.when(F.col("is_delay_rate_eligible"), 1).otherwise(0)).cast("long").alias("eligible_flights"),
        F.sum(F.when(F.col("is_delay_rate_eligible") & (F.col("is_delayed") == 1), 1).otherwise(0)).cast("long").alias("delayed_flights"),
        F.sum(F.when(F.col("is_delay_rate_eligible") & (F.col("is_delayed") == 0), 1).otherwise(0)).cast("long").alias("non_delayed_flights"),
        F.sum(F.when(F.col("cancelled") == 1, 1).otherwise(0)).cast("long").alias("cancelled_flights"),
        F.sum(F.when(F.col("diverted") == 1, 1).otherwise(0)).cast("long").alias("diverted_flights"),
        F.sum(F.when(F.col("arrival_delay").isNull(), 1).otherwise(0)).cast("long").alias("missing_arrival_delay_flights"),
        rate(F.sum(F.when(F.col("is_delay_rate_eligible") & (F.col("is_delayed") == 1), 1).otherwise(0)), F.sum(F.when(F.col("is_delay_rate_eligible"), 1).otherwise(0))).alias("delay_rate_pct"),
        rate(F.sum(F.when(F.col("cancelled") == 1, 1).otherwise(0)), F.count(F.lit(1))).alias("cancellation_rate_pct"),
        rate(F.sum(F.when(F.col("diverted") == 1, 1).otherwise(0)), F.count(F.lit(1))).alias("diversion_rate_pct"),
        F.avg(F.when(F.col("is_delay_rate_eligible"), F.col("arrival_delay"))).alias("avg_arrival_delay_minutes"),
        F.sum(F.when(F.col("is_delay_rate_eligible") & F.col("arrival_delay").isNotNull(), 1).otherwise(0)).cast("long").alias("avg_arrival_delay_eligible_flights"),
        F.avg(F.when((F.col("cancelled") == 0) & F.col("departure_delay").isNotNull(), F.col("departure_delay"))).alias("avg_departure_delay_minutes"),
        F.sum(F.when((F.col("cancelled") == 0) & F.col("departure_delay").isNotNull(), 1).otherwise(0)).cast("long").alias("avg_departure_delay_eligible_flights"),
        F.sum(F.when(F.col("arrival_delay").isNull(), 1).otherwise(0)).cast("long").alias("missing_delay_quality_flights"),
        F.sum(F.when(~F.col("is_valid_scheduled_time"), 1).otherwise(0)).cast("long").alias("invalid_scheduled_time_flights"),
        F.sum(F.when(~F.col("is_valid_flight_date"), 1).otherwise(0)).cast("long").alias("invalid_flight_date_flights"),
    ]


def aggregate(df: DataFrame, dimensions: list[str]) -> DataFrame:
    grouped = df.groupBy(*dimensions).agg(*_metrics(dimensions))
    return grouped


def build_airline(df: DataFrame, airlines: DataFrame) -> DataFrame:
    _require_schema(airlines, {"iata_code": "string", "airline": "string"}, "airlines")
    labels = airlines.select(F.upper(F.trim("iata_code")).alias("airline"), F.col("airline").alias("airline_name"))
    _assert_unique(labels.filter(F.col("airline").isNotNull()), "airline", "airline reference codes")
    return aggregate(df, ["airline"]).join(labels, "airline", "left")


def _assert_unique(df: DataFrame, key: str, label: str) -> None:
    duplicate = df.groupBy(key).count().filter(F.col("count") > 1).limit(1).count()
    if duplicate:
        raise RuntimeError(f"Ambiguous {label}: {key} is not unique; refusing a multiplying join")


def _require_schema(df: DataFrame, expected: dict[str, str], label: str) -> None:
    actual = {field.name.lower(): field.dataType.simpleString().lower() for field in df.schema.fields}
    mismatches = {
        name: {"expected": data_type, "actual": actual.get(name)}
        for name, data_type in expected.items()
        if actual.get(name) != data_type
    }
    if mismatches:
        raise RuntimeError(f"Unexpected schema for {label}: {mismatches}")


def _airport_dimension(mapping: DataFrame, airports: DataFrame, bts: DataFrame) -> tuple[DataFrame, DataFrame]:
    _require_schema(mapping, {"airport_id": "int", "iata_code": "string"}, "airport_id_mapping")
    _require_schema(airports, {"iata_code": "string", "airport": "string", "city": "string", "state": "string", "country": "string"}, "airports")
    _require_schema(bts, {"airport_id": "int", "airport": "string", "display_airport_name": "string", "display_airport_city_name_full": "string", "airport_state_code": "string", "airport_country_code_iso": "string"}, "bts_airport_reference")
    mapping = mapping.select(F.col("airport_id").cast("int"), F.upper(F.trim("iata_code")).alias("airport_code"))
    bts = bts.select(
        F.col("airport_id").cast("int"), F.upper(F.trim("airport")).alias("bts_iata_code"),
        F.col("display_airport_name").alias("bts_airport_name"),
        F.col("display_airport_city_name_full").alias("bts_city_name"),
        F.col("airport_state_code").alias("bts_state_code"),
        F.col("airport_country_code_iso").alias("bts_country_code"),
    )
    airports = airports.select(F.upper(F.trim("iata_code")).alias("airport_code"), F.col("airport").alias("airport_name"), "city", "state", "country")
    for data, key, label in ((mapping, "airport_id", "airport ID mapping IDs"), (mapping, "airport_code", "airport ID mapping codes"), (airports, "airport_code", "airport reference codes")):
        _assert_unique(data.filter(F.col(key).isNotNull()), key, label)
    # BTS airport IDs repeat across historical/name variants. Collapse rows
    # only when their complete displayed reference tuple is identical. If
    # variants conflict, preserve the IATA/airport dimension but omit BTS
    # enrichment for that ID instead of choosing an arbitrary name.
    bts_fields = ["bts_iata_code", "bts_airport_name", "bts_city_name", "bts_state_code", "bts_country_code"]
    bts_by_id = bts.groupBy("airport_id").agg(
        F.count(F.lit(1)).cast("long").alias("_bts_source_rows"),
        F.countDistinct(F.struct(*[F.col(name) for name in bts_fields])).cast("long").alias("_bts_variants"),
        *[F.min(name).alias(name) for name in bts_fields],
    )
    bts_quality = bts_by_id.agg(
        F.count(F.lit(1)).cast("long").alias("bts_distinct_ids"),
        F.sum(F.when(F.col("_bts_source_rows") > 1, 1).otherwise(0)).cast("long").alias("ids_with_duplicate_rows"),
        F.sum(F.when(F.col("_bts_variants") > 1, 1).otherwise(0)).cast("long").alias("ids_with_conflicting_reference_variants"),
        F.sum(F.col("_bts_source_rows") - 1).cast("long").alias("excess_bts_rows"),
    )
    bts_unique = bts_by_id.filter(F.col("_bts_variants") == 1).drop("_bts_source_rows", "_bts_variants")
    # Start from the 2015 IATA reference so both numeric identifiers and
    # already-normalized codes resolve to the same dimension.
    dimension = airports.join(mapping, "airport_code", "left").join(bts_unique, "airport_id", "left")
    dimension = dimension.withColumn("_airport_reference_found", F.lit(True))
    # A stale/conflicting BTS IATA code must not decorate a different mapped code.
    dimension = dimension.withColumn(
        "_bts_code_matches",
        F.col("bts_iata_code").isNull() | (F.col("bts_iata_code") == F.col("airport_code")),
    )
    for name in bts_fields:
        if name != "bts_iata_code":
            dimension = dimension.withColumn(name, F.when(F.col("_bts_code_matches"), F.col(name)))
    return dimension.drop("bts_iata_code", "_bts_code_matches"), bts_quality


def normalize_airport(code_col: str, mapping: DataFrame) -> DataFrame:
    value = F.upper(F.trim(F.col(code_col)))
    return F.when(value.rlike("^[0-9]+$"), F.col("mapped_code")).otherwise(value)


def build_airport(df: DataFrame, mapping: DataFrame, airports: DataFrame, bts: DataFrame) -> tuple[DataFrame, DataFrame, DataFrame]:
    dimension, bts_quality = _airport_dimension(mapping, airports, bts)
    source = df.withColumn("_origin_id", F.expr("try_cast(origin_airport as int)")).withColumn("_destination_id", F.expr("try_cast(destination_airport as int)"))
    origin_map = dimension.select(F.col("airport_id").alias("_origin_id"), F.col("airport_code").alias("_origin_mapped"))
    dest_map = dimension.select(F.col("airport_id").alias("_destination_id"), F.col("airport_code").alias("_destination_mapped"))
    source = source.join(origin_map, "_origin_id", "left").join(dest_map, "_destination_id", "left")
    roles = []
    for role, raw, mapped in (("origin", "origin_airport", "_origin_mapped"), ("destination", "destination_airport", "_destination_mapped")):
        raw_value = F.upper(F.trim(F.col(raw)))
        normalized = F.when(raw_value.rlike("^[0-9]+$"), F.coalesce(F.col(mapped), raw_value)).otherwise(raw_value)
        normalized = F.when(raw_value.isNull() | (raw_value == ""), F.lit(None).cast("string")).otherwise(normalized)
        roles.append(source.select("*", normalized.alias("airport_code"), raw_value.alias("airport_identifier"), F.lit(role).alias("airport_role")))
    long = roles[0].unionByName(roles[1])
    result = aggregate(long, ["airport_role", "airport_code"])
    # Role-specific delay means: destination arrival performance, origin departure performance.
    result = (result
        .withColumn("avg_arrival_delay_minutes", F.when(F.col("airport_role") == "destination", F.col("avg_arrival_delay_minutes")))
        .withColumn("avg_arrival_delay_eligible_flights", F.when(F.col("airport_role") == "destination", F.col("avg_arrival_delay_eligible_flights")))
        .withColumn("avg_departure_delay_minutes", F.when(F.col("airport_role") == "origin", F.col("avg_departure_delay_minutes")))
        .withColumn("avg_departure_delay_eligible_flights", F.when(F.col("airport_role") == "origin", F.col("avg_departure_delay_eligible_flights"))))
    result = result.join(dimension, "airport_code", "left").select(
        "airport_role", "airport_code",
        F.coalesce(F.col("_airport_reference_found"), F.lit(False)).alias("airport_reference_found"),
        "total_flights", "eligible_flights",
        "delayed_flights", "non_delayed_flights", "cancelled_flights",
        "diverted_flights", "missing_arrival_delay_flights", "delay_rate_pct",
        "cancellation_rate_pct", "diversion_rate_pct", "avg_arrival_delay_minutes",
        "avg_arrival_delay_eligible_flights", "avg_departure_delay_minutes",
        "avg_departure_delay_eligible_flights", "missing_delay_quality_flights",
        "invalid_scheduled_time_flights", "invalid_flight_date_flights",
        "airport_id", "airport_name", "city", "state", "country",
        "bts_airport_name", "bts_city_name", "bts_state_code", "bts_country_code",
    )
    unmatched = (result.filter(~F.col("airport_reference_found"))
        .withColumn("airport_identifier", F.col("airport_code"))
        .withColumn("match_status",
            F.when(F.col("airport_code").isNull(), F.lit("null_code"))
             .when(F.col("airport_code").rlike("^[0-9]+$"), F.lit("unmatched_identifier"))
             .otherwise(F.lit("unmatched_code")))
        .select("airport_role", "match_status", "airport_code", "airport_identifier", F.col("total_flights").alias("flight_references")))
    return result, unmatched, bts_quality


def build_monthly(df: DataFrame) -> DataFrame:
    prepared = df.withColumn("year", F.year("flight_date")).withColumn("month", F.month("flight_date"))
    return aggregate(prepared, ["year", "month"])


def build_hour(df: DataFrame) -> DataFrame:
    prepared = df.withColumn("scheduled_hour", F.when(F.col("is_valid_scheduled_time"), F.col("scheduled_hour")))
    return aggregate(prepared, ["scheduled_hour"])


def build_causes(df: DataFrame) -> DataFrame:
    eligible = F.col("is_delay_rate_eligible")
    source_causes = [source for _, source in CAUSE_FIELDS]
    any_reported = F.greatest(*[F.col(c).isNotNull().cast("int") for c in source_causes]) == 1
    any_positive = F.greatest(*[F.coalesce((F.col(c) > 0).cast("int"), F.lit(0)) for c in source_causes]) == 1
    long = df.select("is_delay_rate_eligible", "is_delayed", *source_causes).withColumn("has_cause_information", any_reported).withColumn("has_positive_cause", any_positive)
    expressions = [
        F.count(F.lit(1)).cast("long").alias("total_flights"),
        F.sum(F.when(eligible, 1).otherwise(0)).cast("long").alias("eligible_flights"),
        F.sum(F.when(eligible & (F.col("is_delayed") == 1), 1).otherwise(0)).cast("long").alias("delayed_eligible_flights"),
        F.sum(F.when(eligible & F.col("has_cause_information"), 1).otherwise(0)).cast("long").alias("flights_with_reported_cause_information"),
        F.sum(F.when(eligible & ~F.col("has_cause_information"), 1).otherwise(0)).cast("long").alias("flights_missing_all_cause_information"),
        F.sum(F.when(eligible & F.col("has_cause_information") & ~F.col("has_positive_cause"), 1).otherwise(0)).cast("long").alias("flights_with_zero_reported_causes"),
        F.sum(F.when(eligible & F.col("has_positive_cause"), 1).otherwise(0)).cast("long").alias("flights_with_positive_cause"),
    ]
    for cause, source in CAUSE_FIELDS:
        expressions.extend([
            F.sum(F.when(eligible & F.col(source).isNotNull(), 1).otherwise(0)).cast("long").alias(f"{cause}_reported"),
            F.sum(F.when(eligible & (F.col(source) > 0), 1).otherwise(0)).cast("long").alias(f"{cause}_positive"),
            F.sum(F.when(eligible, F.coalesce(F.col(source), F.lit(0))).otherwise(0)).cast("long").alias(f"{cause}_minutes"),
        ])
    cause_minutes = [F.coalesce(F.col(f"{cause}_minutes"), F.lit(0)) for cause, _ in CAUSE_FIELDS]
    expressions.append(sum(cause_minutes[1:], cause_minutes[0]).alias("all_cause_minutes"))
    stats = long.agg(*expressions)
    per_cause_columns = {
        f"{cause}_{suffix}"
        for cause, _ in CAUSE_FIELDS
        for suffix in ("reported", "positive", "minutes")
    }
    shared_columns = [name for name in stats.columns if name not in per_cause_columns]
    items = [F.struct(
        F.lit(cause).alias("cause"),
        F.col(f"{cause}_reported").alias("flights_with_reported_value"),
        F.col(f"{cause}_positive").alias("flights_with_positive_minutes"),
        F.col(f"{cause}_minutes").alias("cause_delay_minutes"),
    ) for cause, _ in CAUSE_FIELDS]
    return (stats.select(F.explode(F.array(*items)).alias("item"), *shared_columns)
        .select("item.*", *shared_columns)
        .withColumn("cause_minute_contribution_pct", rate("cause_delay_minutes", "all_cause_minutes")))


def create_spark(app_name: str) -> SparkSession:
    spark = SparkSession.builder.appName(app_name).enableHiveSupport().getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def positive_integer(value: str) -> int:
    try:
        number = int(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError("expected a positive integer") from error
    if number <= 0:
        raise argparse.ArgumentTypeError("expected a positive integer")
    return number


def hdfs_base_path(value: str) -> str:
    value = value.strip()
    try:
        parsed = urlsplit(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError("base path must be a valid HDFS URI") from error
    if (parsed.scheme.lower() != "hdfs" or not parsed.hostname or not parsed.path.startswith("/")
            or parsed.path == "/" or parsed.username or parsed.password or parsed.query
            or parsed.fragment or any(part == ".." for part in parsed.path.split("/"))
            or any(character.isspace() for character in value)):
        raise argparse.ArgumentTypeError("base path must be an absolute HDFS URI without credentials or suffixes")
    return value.rstrip("/")


def validate_and_report_output(
    name: str,
    frame: DataFrame,
    *,
    strict: bool = True,
    expected_population: dict[str, int] = EXPECTED_POPULATION,
) -> None:
    """Stream KPI rows (small aggregates only) and reconcile their populations.

    ``strict=True`` (the default) reconciles against the production baseline.
    ``strict=False`` still streams and prints every KPI but skips the hardcoded
    production reconciliation, which is required for the small demo extract.
    """
    additive = tuple(expected_population)
    totals = {metric: 0 for metric in additive}
    role_totals: dict[str, dict[str, int]] = {}
    role_group_counts: dict[str, int] = {}
    reference_totals: dict[str, dict[bool, dict[str, int]]] = {}
    row_count = 0
    keys: list[tuple[object, ...]] = []
    cause_rows: list[dict[str, object]] = []
    for row in frame.toLocalIterator():
        values = row.asDict(recursive=True)
        row_count += 1
        if name == "kpi_causes":
            cause_rows.append(values)
            continue
        if name == "kpi_airport":
            role = values["airport_role"]
            scope = role_totals.setdefault(role, {metric: 0 for metric in additive})
            role_group_counts[role] = role_group_counts.get(role, 0) + 1
            found = bool(values["airport_reference_found"])
            reference_scope = reference_totals.setdefault(role, {}).setdefault(
                found, {"groups": 0, "flight_references": 0}
            )
            reference_scope["groups"] += 1
            reference_scope["flight_references"] += int(values["total_flights"] or 0)
        else:
            scope = totals
        for metric in additive:
            scope[metric] += int(values.get(metric) or 0)
        if name == "kpi_airline":
            keys.append((values.get("airline"),))
        elif name == "kpi_monthly":
            keys.append((values.get("year"), values.get("month")))
        elif name == "kpi_hour":
            keys.append((values.get("scheduled_hour"),))

    if name == "kpi_airport":
        if set(role_totals) != {"origin", "destination"}:
            raise RuntimeError(f"Airport role output is incomplete: {sorted(role_totals)}")
        for role in ("origin", "destination"):
            values = role_totals[role]
            print(f"{name}/{role}: groups={role_group_counts[role]}; metrics={values}", flush=True)
            print(f"{name}/{role} airport-reference coverage: {reference_totals[role]}", flush=True)
            if strict:
                _check_population(f"{name}/{role}", values, expected_population)
    elif name == "kpi_causes":
        if len(cause_rows) != len(CAUSE_FIELDS):
            raise RuntimeError(f"Expected {len(CAUSE_FIELDS)} cause rows, got {len(cause_rows)}")
        population_fields = (
            "total_flights", "eligible_flights", "delayed_eligible_flights",
            "flights_with_reported_cause_information", "flights_missing_all_cause_information",
            "flights_with_zero_reported_causes", "flights_with_positive_cause", "all_cause_minutes",
        )
        population = {key: cause_rows[0][key] for key in population_fields}
        if any(any(item[key] != value for key, value in population.items()) for item in cause_rows[1:]):
            raise RuntimeError("Cause population summary differs between cause rows")
        shares = [row["cause_minute_contribution_pct"] for row in cause_rows]
        if population["all_cause_minutes"]:
            contribution = sum(float(share or 0.0) for share in shares)
            if abs(contribution - 100.0) > 1e-8:
                raise RuntimeError(f"Cause minute contributions sum to {contribution}, expected 100")
        print(f"{name}: rows={row_count}; population={population}", flush=True)
        for item in sorted(cause_rows, key=lambda item: str(item["cause"])):
            print({key: item[key] for key in (
                "cause", "flights_with_reported_value", "flights_with_positive_minutes",
                "cause_delay_minutes", "cause_minute_contribution_pct",
            )}, flush=True)
        if strict:
            if population["total_flights"] != EXPECTED_SOURCE_COUNT or population["eligible_flights"] != EXPECTED_POPULATION["eligible_flights"]:
                raise RuntimeError(f"Cause population does not reconcile: {population}")
            if population["delayed_eligible_flights"] != EXPECTED_POPULATION["delayed_flights"]:
                raise RuntimeError(f"Cause delayed-flight count does not reconcile: {population}")
    else:
        if strict:
            _check_population(name, totals, expected_population)
            if name == "kpi_monthly" and set(keys) != {(2015, month) for month in range(1, 13)}:
                raise RuntimeError(f"Expected all 12 months of 2015, got {sorted(keys, key=str)}")
            if name == "kpi_hour" and any(hour is not None and not 0 <= hour < 24 for (hour,) in keys):
                raise RuntimeError(f"Scheduled hour outside [0, 23] found: {keys}")
        print(f"{name}: groups={row_count}; metrics={totals}; keys={sorted(keys, key=str)}", flush=True)


def _check_population(
    label: str,
    values: dict[str, int],
    expected: dict[str, int] = EXPECTED_POPULATION,
) -> None:
    mismatches = {
        metric: {"expected": value, "actual": values.get(metric)}
        for metric, value in expected.items()
        if values.get(metric) != value
    }
    if mismatches:
        raise RuntimeError(f"{label} does not reconcile to the curated baseline: {mismatches}")


def run(
    spark: SparkSession,
    base_path: str,
    selected: list[str],
    write: bool,
    database: str = "flight_delay",
    source_table: str = "curated_flights",
    reference_database: str = "flight_delay",
    expected_rows: int = EXPECTED_SOURCE_COUNT,
    strict: bool = True,
) -> None:
    source_name = qualified(database, source_table)
    full_source = spark.table(source_name)
    _require_schema(full_source, CURATED_TYPES, source_name)
    # Keep only analytic inputs and cache them on executor-local disk for this
    # application. Five KPI actions plus the airport audit otherwise rescan
    # all 162 HDFS partitions repeatedly. Spark removes these temporary blocks
    # when the application stops; no HDFS or catalog output is created.
    source = full_source.select(*CURATED_TYPES.keys()).persist(StorageLevel.DISK_ONLY)
    try:
        source_count = source.count()
        if source_count != expected_rows:
            raise RuntimeError(
                f"Curated source row count mismatch: expected {expected_rows:,}, "
                f"got {source_count:,}"
            )
        print(f"Curated source rows: {source_count:,}", flush=True)
        _run_outputs(
            spark, source, base_path, selected, write,
            reference_database=reference_database, strict=strict,
        )
    finally:
        source.unpersist(blocking=True)


def _run_outputs(
    spark: SparkSession,
    source: DataFrame,
    base_path: str,
    selected: list[str],
    write: bool,
    reference_database: str = "flight_delay",
    strict: bool = True,
) -> None:
    builders = {
        "kpi_monthly": lambda: build_monthly(source),
        "kpi_hour": lambda: build_hour(source),
        "kpi_causes": lambda: build_causes(source),
    }
    airlines_ref = qualified(reference_database, "airlines")
    mapping_ref = qualified(reference_database, "airport_id_mapping")
    airports_ref = qualified(reference_database, "airports")
    bts_ref = qualified(reference_database, "bts_airport_reference")
    print(f"KPI reference database: {reference_database}", flush=True)
    if "kpi_airline" in selected:
        builders["kpi_airline"] = lambda: build_airline(source, spark.table(airlines_ref))
    airport = None
    if "kpi_airport" in selected:
        airport, unmatched, bts_quality = build_airport(
            source, spark.table(mapping_ref),
            spark.table(airports_ref), spark.table(bts_ref),
        )
        airport.persist(StorageLevel.MEMORY_AND_DISK)
        builders["kpi_airport"] = lambda: airport
        print("Airport unmatched/null code references by role:", flush=True)
        unmatched_summary = list(unmatched.groupBy("airport_role", "match_status").agg(
            F.count(F.lit(1)).cast("long").alias("unmatched_groups"),
            F.sum("flight_references").cast("long").alias("flight_references"),
        ).toLocalIterator())
        if not unmatched_summary:
            print("No unmatched airport groups or null airport codes.", flush=True)
        for row in unmatched_summary:
            print(row.asDict(), flush=True)
        for row in unmatched.toLocalIterator():
            print(row.asDict(), flush=True)
        print("BTS airport-reference quality:", bts_quality.first().asDict(), flush=True)
    outputs = {name: builders[name]() for name in selected}
    if write:
        fs_conf = spark.sparkContext._jsc.hadoopConfiguration()
        for name in selected:
            target = f"{base_path.rstrip('/')}/{name}"
            path = spark._jvm.org.apache.hadoop.fs.Path(target)
            if path.getFileSystem(fs_conf).exists(path):
                raise FileExistsError(f"Refusing to overwrite existing output: {target}")
    for name in selected:
        frame = outputs[name]
        print(f"{name} schema: {frame.schema.simpleString()}", flush=True)
        validate_and_report_output(name, frame, strict=strict)
    if write:
        for name in selected:
            frame = outputs[name]
            target = f"{base_path.rstrip('/')}/{name}"
            path = spark._jvm.org.apache.hadoop.fs.Path(target)
            if path.getFileSystem(fs_conf).exists(path):
                raise FileExistsError(f"Refusing to overwrite existing output: {target}")
            frame.write.mode("errorifexists").parquet(target)
            print(f"Wrote {target}", flush=True)
    if airport is not None:
        airport.unpersist(blocking=True)


def is_production_configuration(
    database: str = "flight_delay",
    source_table: str = "curated_flights",
    reference_database: str = "flight_delay",
    expected_rows: int = EXPECTED_SOURCE_COUNT,
) -> bool:
    """True only when every option is at its production default.

    Production runs reconcile against the hardcoded baseline. Demo runs relax
    those checks because the small extract cannot match production populations.
    """
    return (
        database == "flight_delay"
        and source_table == "curated_flights"
        and reference_database == "flight_delay"
        and expected_rows == EXPECTED_SOURCE_COUNT
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--outputs", nargs="+", choices=OUTPUTS, default=list(OUTPUTS))
    parser.add_argument("--base-path", type=hdfs_base_path, default=DEFAULT_BASE)
    parser.add_argument("--database", default="flight_delay", help="Hive database holding the curated source (default: flight_delay).")
    parser.add_argument("--source-table", default="curated_flights", help="Curated source table (default: curated_flights).")
    parser.add_argument("--reference-database", default="flight_delay", help="Hive database for read-only reference tables (default: flight_delay).")
    parser.add_argument("--expected-rows", type=positive_integer, default=EXPECTED_SOURCE_COUNT, help=f"Expected source row count (default: {EXPECTED_SOURCE_COUNT}).")
    parser.add_argument("--write", action="store_true", help="Persist KPI Parquet outputs to HDFS; default is read-only validation.")
    parser.add_argument("--app-name", default="FlightDelayAnalytics")
    args = parser.parse_args()
    strict = is_production_configuration(
        args.database, args.source_table, args.reference_database, args.expected_rows
    )
    spark = create_spark(args.app_name)
    try:
        uri = spark.sparkContext._jsc.hadoopConfiguration().get("hive.metastore.uris")
        if uri != "thrift://hive-metastore:9083":
            raise RuntimeError(f"Expected remote Hive Metastore, got {uri!r}")
        run(
            spark, args.base_path, args.outputs, args.write,
            database=args.database, source_table=args.source_table,
            reference_database=args.reference_database,
            expected_rows=args.expected_rows, strict=strict,
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
