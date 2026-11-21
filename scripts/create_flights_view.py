from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("CreateCleanFlightsView")
    .enableHiveSupport()
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")
spark.sql("USE flight_delay")

spark.sql("""
    CREATE OR REPLACE VIEW flights AS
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

    FROM raw_flights
    WHERE UPPER(year) <> 'YEAR'
""")

print("===== CLEAN FLIGHTS SAMPLE =====")
spark.sql("SELECT * FROM flights LIMIT 5").show(truncate=False)

print("===== FLIGHTS SCHEMA =====")
spark.sql("DESCRIBE flights").show(40, truncate=False)

spark.stop()
