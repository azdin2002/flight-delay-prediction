from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("CreateAirportsView")
    .enableHiveSupport()
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")
spark.sql("USE flight_delay")

spark.sql("""
    CREATE OR REPLACE VIEW airports AS
    SELECT
        iata_code,
        airport,
        city,
        state,
        country,
        CAST(latitude AS DOUBLE) AS latitude,
        CAST(longitude AS DOUBLE) AS longitude
    FROM raw_airports
    WHERE UPPER(iata_code) <> 'IATA_CODE'
""")

print("===== CLEAN AIRPORTS SAMPLE =====")
spark.sql("SELECT * FROM airports LIMIT 5").show(truncate=False)

print("===== AIRPORT COUNT =====")
print(spark.sql("SELECT COUNT(*) FROM airports").first()[0])

print("===== COORDINATE TYPES =====")
spark.sql("DESCRIBE airports").show(truncate=False)

spark.stop()
