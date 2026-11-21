from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("CreateRawFlightsTable")
    .enableHiveSupport()
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")
spark.sql("USE flight_delay")

spark.sql("""
    CREATE EXTERNAL TABLE IF NOT EXISTS raw_flights (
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
""")

print("===== RAW FLIGHTS TABLE CREATED =====")
spark.sql("DESCRIBE raw_flights").show(40, truncate=False)

print("===== FIRST 5 FLIGHTS =====")
spark.sql("SELECT * FROM raw_flights LIMIT 5").show(truncate=False)

spark.stop()
