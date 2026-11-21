from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("CreateBtsAirportReferenceView")
    .enableHiveSupport()
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")
spark.sql("USE flight_delay")

spark.sql("""
    CREATE OR REPLACE VIEW bts_airport_reference AS
    SELECT
        CAST(airport_id AS INT) AS airport_id,
        airport,
        display_airport_name,
        display_airport_city_name_full,
        airport_country_code_iso,
        airport_state_name,
        airport_state_code
    FROM raw_bts_coordinates
    WHERE UPPER(airport_id) <> 'AIRPORT_ID'
""")

print("===== BTS AIRPORT REFERENCE SAMPLE =====")
spark.sql("""
    SELECT *
    FROM bts_airport_reference
    LIMIT 5
""").show(truncate=False)

print("===== BTS REFERENCE COUNT =====")
print(spark.sql("""
    SELECT COUNT(*)
    FROM bts_airport_reference
""").first()[0])

print("===== BTS REFERENCE SCHEMA =====")
spark.sql("DESCRIBE bts_airport_reference").show(truncate=False)

spark.stop()
