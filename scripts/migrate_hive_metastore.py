#!/usr/bin/env python3

import argparse

from pyspark.sql import SparkSession

METASTORE_URI = "thrift://hive-metastore:9083"
WAREHOUSE = "hdfs://namenode:9000/warehouse/tablespace/managed/hive"

EXPECTED_COUNTS = {
    "airlines": 14,
    "airports": 322,
    "airport_id_mapping": 307,
    "bts_airport_reference": 20298,
    "flights": 5819079,
}

RAW_TABLES = [
    """
    CREATE EXTERNAL TABLE IF NOT EXISTS flight_delay.raw_airlines (
        iata_code STRING,
        airline STRING
    )
    ROW FORMAT SERDE
      'org.apache.hadoop.hive.serde2.OpenCSVSerde'
    WITH SERDEPROPERTIES (
      'separatorChar' = ',',
      'quoteChar' = '"',
      'escapeChar' = '\\\\'
    )
    STORED AS TEXTFILE
    LOCATION 'hdfs://namenode:9000/flight-delay/raw/airlines'
    TBLPROPERTIES ('skip.header.line.count' = '1')
    """,
    """
    CREATE EXTERNAL TABLE IF NOT EXISTS flight_delay.raw_airports (
        iata_code STRING,
        airport STRING,
        city STRING,
        state STRING,
        country STRING,
        latitude STRING,
        longitude STRING
    )
    ROW FORMAT SERDE
      'org.apache.hadoop.hive.serde2.OpenCSVSerde'
    WITH SERDEPROPERTIES (
      'separatorChar' = ',',
      'quoteChar' = '"',
      'escapeChar' = '\\\\'
    )
    STORED AS TEXTFILE
    LOCATION 'hdfs://namenode:9000/flight-delay/raw/airports'
    TBLPROPERTIES ('skip.header.line.count' = '1')
    """,
    """
    CREATE EXTERNAL TABLE IF NOT EXISTS flight_delay.raw_airport_id_mapping (
        airport_id STRING,
        iata_code STRING,
        origin_flights STRING,
        destination_flights STRING
    )
    ROW FORMAT SERDE
      'org.apache.hadoop.hive.serde2.OpenCSVSerde'
    WITH SERDEPROPERTIES (
      'separatorChar' = ',',
      'quoteChar' = '"',
      'escapeChar' = '\\\\'
    )
    STORED AS TEXTFILE
    LOCATION 'hdfs://namenode:9000/flight-delay/reference/airport_id_mapping'
    TBLPROPERTIES ('skip.header.line.count' = '1')
    """,
    """
    CREATE EXTERNAL TABLE IF NOT EXISTS flight_delay.raw_bts_coordinates (
        airport_id STRING,
        airport STRING,
        display_airport_name STRING,
        display_airport_city_name_full STRING,
        airport_country_code_iso STRING,
        airport_state_name STRING,
        airport_state_code STRING
    )
    ROW FORMAT SERDE
      'org.apache.hadoop.hive.serde2.OpenCSVSerde'
    WITH SERDEPROPERTIES (
      'separatorChar' = ',',
      'quoteChar' = '"',
      'escapeChar' = '\\\\'
    )
    STORED AS TEXTFILE
    LOCATION 'hdfs://namenode:9000/flight-delay/reference/bts_master_coordinate'
    TBLPROPERTIES ('skip.header.line.count' = '1')
    """,
    """
    CREATE EXTERNAL TABLE IF NOT EXISTS flight_delay.raw_flights (
        year STRING,
        month STRING,
        day STRING,
        day_of_week STRING,
        airline STRING,
        flight_number STRING,
        tail_number STRING,
        origin_airport STRING,
        destination_airport STRING,
        scheduled_departure STRING,
        departure_time STRING,
        departure_delay STRING,
        taxi_out STRING,
        wheels_off STRING,
        scheduled_time STRING,
        elapsed_time STRING,
        air_time STRING,
        distance STRING,
        wheels_on STRING,
        taxi_in STRING,
        scheduled_arrival STRING,
        arrival_time STRING,
        arrival_delay STRING,
        diverted STRING,
        cancelled STRING,
        cancellation_reason STRING,
        air_system_delay STRING,
        security_delay STRING,
        airline_delay STRING,
        late_aircraft_delay STRING,
        weather_delay STRING
    )
    ROW FORMAT SERDE
      'org.apache.hadoop.hive.serde2.OpenCSVSerde'
    WITH SERDEPROPERTIES (
      'separatorChar' = ',',
      'quoteChar' = '"',
      'escapeChar' = '\\\\'
    )
    STORED AS TEXTFILE
    LOCATION 'hdfs://namenode:9000/flight-delay/raw/flights'
    TBLPROPERTIES ('skip.header.line.count' = '1')
    """,
]
RAW_TABLE_NAMES = (
    "raw_airlines",
    "raw_airports",
    "raw_airport_id_mapping",
    "raw_bts_coordinates",
    "raw_flights",
)

VIEWS = {
    "airlines": """
        SELECT iata_code, airline
        FROM flight_delay.raw_airlines
        WHERE UPPER(iata_code) <> 'IATA_CODE'
    """,
    "airports": """
        SELECT
            iata_code, airport, city, state, country,
            CAST(latitude AS DOUBLE) AS latitude,
            CAST(longitude AS DOUBLE) AS longitude
        FROM flight_delay.raw_airports
        WHERE UPPER(iata_code) <> 'IATA_CODE'
    """,
    "airport_id_mapping": """
        SELECT
            CAST(airport_id AS INT) AS airport_id,
            iata_code,
            CAST(origin_flights AS BIGINT) AS origin_flights,
            CAST(destination_flights AS BIGINT) AS destination_flights
        FROM flight_delay.raw_airport_id_mapping
        WHERE UPPER(airport_id) <> 'AIRPORT_ID'
    """,
    "bts_airport_reference": """
        SELECT
            CAST(airport_id AS INT) AS airport_id,
            airport,
            display_airport_name,
            display_airport_city_name_full,
            airport_country_code_iso,
            airport_state_name,
            airport_state_code
        FROM flight_delay.raw_bts_coordinates
        WHERE UPPER(airport_id) <> 'AIRPORT_ID'
    """,
    "flights": """
        SELECT
            TRY_CAST(year AS INT) AS year,
            TRY_CAST(month AS INT) AS month,
            TRY_CAST(day AS INT) AS day,
            TRY_CAST(day_of_week AS INT) AS day_of_week,
            NULLIF(TRIM(airline), '') AS airline,
            TRY_CAST(flight_number AS INT) AS flight_number,
            NULLIF(TRIM(tail_number), '') AS tail_number,
            NULLIF(TRIM(origin_airport), '') AS origin_airport,
            NULLIF(TRIM(destination_airport), '') AS destination_airport,
            TRY_CAST(scheduled_departure AS INT) AS scheduled_departure,
            TRY_CAST(NULLIF(departure_time, '') AS INT) AS departure_time,
            TRY_CAST(NULLIF(departure_delay, '') AS INT) AS departure_delay,
            TRY_CAST(NULLIF(taxi_out, '') AS INT) AS taxi_out,
            TRY_CAST(NULLIF(wheels_off, '') AS INT) AS wheels_off,
            TRY_CAST(NULLIF(scheduled_time, '') AS INT) AS scheduled_time,
            TRY_CAST(NULLIF(elapsed_time, '') AS INT) AS elapsed_time,
            TRY_CAST(NULLIF(air_time, '') AS INT) AS air_time,
            TRY_CAST(distance AS INT) AS distance,
            TRY_CAST(NULLIF(wheels_on, '') AS INT) AS wheels_on,
            TRY_CAST(NULLIF(taxi_in, '') AS INT) AS taxi_in,
            TRY_CAST(scheduled_arrival AS INT) AS scheduled_arrival,
            TRY_CAST(NULLIF(arrival_time, '') AS INT) AS arrival_time,
            TRY_CAST(NULLIF(arrival_delay, '') AS INT) AS arrival_delay,
            TRY_CAST(diverted AS INT) AS diverted,
            TRY_CAST(cancelled AS INT) AS cancelled,
            NULLIF(TRIM(cancellation_reason), '') AS cancellation_reason,
            TRY_CAST(NULLIF(air_system_delay, '') AS INT) AS air_system_delay,
            TRY_CAST(NULLIF(security_delay, '') AS INT) AS security_delay,
            TRY_CAST(NULLIF(airline_delay, '') AS INT) AS airline_delay,
            TRY_CAST(NULLIF(late_aircraft_delay, '') AS INT) AS late_aircraft_delay,
            TRY_CAST(NULLIF(weather_delay, '') AS INT) AS weather_delay
        FROM flight_delay.raw_flights
        WHERE UPPER(year) <> 'YEAR'
    """,
}


def print_plan() -> None:
    print("READ-ONLY MIGRATION PLAN", flush=True)
    print("1. CREATE DATABASE IF NOT EXISTS flight_delay.", flush=True)
    print(
        "2. Register recovered external tables: " + ", ".join(RAW_TABLE_NAMES),
        flush=True,
    )
    print(
        "3. CREATE OR REPLACE VIEW: " + ", ".join(VIEWS),
        flush=True,
    )
    counts = ", ".join(
        f"{name}={count}" for name, count in EXPECTED_COUNTS.items()
    )
    print(f"4. Validate expected row counts: {counts}", flush=True)
    print("No Metastore connection opened; no SQL executed.", flush=True)
    print("Pass --apply to execute this plan.", flush=True)


def run_migration(*, apply: bool = False) -> None:
    if not apply:
        raise RuntimeError("Metadata migration requires explicit apply=True.")

    spark = (
        SparkSession.builder
        .appName("RestoreFlightDelayHiveMetastore")
        .config("spark.sql.catalogImplementation", "hive")
        .config("spark.sql.hive.metastore.version", "4.1.0")
        .config("spark.sql.hive.metastore.jars", "maven")
        .config("spark.sql.warehouse.dir", WAREHOUSE)
        .enableHiveSupport()
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:
        print("\n=== CONNECTED HIVE METASTORE ===", flush=True)
        print(f"Metastore: {METASTORE_URI}", flush=True)

        spark.sql("""
            CREATE DATABASE IF NOT EXISTS flight_delay
            COMMENT 'Flight Delay Prediction project database'
        """)

        print("\n=== REGISTERING RAW EXTERNAL TABLES ===", flush=True)

        for statement in RAW_TABLES:
            spark.sql(statement)

        print("Registered 5 raw external tables.", flush=True)

        print("\n=== RECREATING CLEAN VIEWS ===", flush=True)

        for name, query in VIEWS.items():
            spark.sql(
                f"CREATE OR REPLACE VIEW flight_delay.{name} AS {query}"
            )
            print(f"Created view: {name}", flush=True)

        print("\n=== VALIDATING OBJECTS ===", flush=True)

        spark.sql("SHOW TABLES IN flight_delay").show(
            20, truncate=False
        )

        failures = []

        for name, expected in EXPECTED_COUNTS.items():
            actual = spark.sql(
                f"SELECT COUNT(*) FROM flight_delay.{name}"
            ).first()[0]

            status = "OK" if actual == expected else "MISMATCH"

            print(
                f"{name}: {actual:,} rows "
                f"(expected {expected:,}) [{status}]",
                flush=True,
            )

            if actual != expected:
                failures.append(name)

        if failures:
            raise RuntimeError(
                "Validation failed for: " + ", ".join(failures)
            )

        print(
            "\nSUCCESS: Hive metadata restored and all counts verified.",
            flush=True,
        )

    finally:
        spark.stop()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Plan or apply the recovered Flight Delay Hive metadata."
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Connect to Hive and execute the metadata migration.",
    )
    args = parser.parse_args(argv)

    if not args.apply:
        print_plan()
        return 0

    print(
        "WARNING: --apply will connect to the Hive Metastore. Existing metadata "
        "may be modified, especially by CREATE OR REPLACE VIEW statements.",
        flush=True,
    )
    run_migration(apply=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
