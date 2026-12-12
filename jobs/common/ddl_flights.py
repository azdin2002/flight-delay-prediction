"""Templated DDL shared by the production and demo flights tables."""

RAW_COLUMNS = (
    "year STRING",
    "month STRING",
    "day STRING",
    "day_of_week STRING",
    "airline STRING",
    "flight_number STRING",
    "tail_number STRING",
    "origin_airport STRING",
    "destination_airport STRING",
    "scheduled_departure STRING",
    "departure_time STRING",
    "departure_delay STRING",
    "taxi_out STRING",
    "wheels_off STRING",
    "scheduled_time STRING",
    "elapsed_time STRING",
    "air_time STRING",
    "distance STRING",
    "wheels_on STRING",
    "taxi_in STRING",
    "scheduled_arrival STRING",
    "arrival_time STRING",
    "arrival_delay STRING",
    "diverted STRING",
    "cancelled STRING",
    "cancellation_reason STRING",
    "air_system_delay STRING",
    "security_delay STRING",
    "airline_delay STRING",
    "late_aircraft_delay STRING",
    "weather_delay STRING",
)


def qualified(database: str, table: str) -> str:
    """Return table as-is when already qualified, else fully qualify it."""
    if "." in table:
        return table
    return f"{database}.{table}"


def raw_flights_create_sql(database: str, table: str, location: str) -> str:
    columns = ",\n        ".join(RAW_COLUMNS)
    return f"""CREATE EXTERNAL TABLE IF NOT EXISTS {qualified(database, table)} (
        {columns}
    )
    ROW FORMAT SERDE
        'org.apache.hadoop.hive.serde2.OpenCSVSerde'
    WITH SERDEPROPERTIES (
        'separatorChar' = ',',
        'quoteChar' = '"',
        'escapeChar' = '\\\\'
    )
    STORED AS TEXTFILE
    LOCATION '{location}'
    TBLPROPERTIES ('skip.header.line.count' = '1')"""


def flights_view_create_sql(database: str, view: str, raw_table: str) -> str:
    return f"""CREATE OR REPLACE VIEW {qualified(database, view)} AS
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

    FROM {qualified(database, raw_table)}
    WHERE UPPER(year) <> 'YEAR'"""
