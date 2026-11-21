from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("CreateAirportMappingView")
    .enableHiveSupport()
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")
spark.sql("USE flight_delay")

spark.sql("""
    CREATE OR REPLACE VIEW airport_id_mapping AS
    SELECT
        CAST(airport_id AS INT) AS airport_id,
        iata_code,
        CAST(origin_flights AS BIGINT) AS origin_flights,
        CAST(destination_flights AS BIGINT) AS destination_flights
    FROM raw_airport_id_mapping
    WHERE UPPER(airport_id) <> 'AIRPORT_ID'
""")

print("===== CLEAN MAPPING SAMPLE =====")
spark.sql("SELECT * FROM airport_id_mapping LIMIT 5").show(truncate=False)

print("===== MAPPING COUNT =====")
print(spark.sql("SELECT COUNT(*) FROM airport_id_mapping").first()[0])

print("===== MAPPING SCHEMA =====")
spark.sql("DESCRIBE airport_id_mapping").show(truncate=False)

spark.stop()
