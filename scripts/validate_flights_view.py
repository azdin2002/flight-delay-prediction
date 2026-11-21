from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("ValidateFlightsView")
    .enableHiveSupport()
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")
spark.sql("USE flight_delay")

print("===== TOTAL FLIGHTS =====")
spark.sql("""
    SELECT COUNT(*) AS total_flights
    FROM flights
""").show()

print("===== DATA QUALITY SUMMARY =====")
spark.sql("""
    SELECT
        COUNT(*) AS total_flights,
        SUM(CASE WHEN cancelled = 1 THEN 1 ELSE 0 END) AS cancelled,
        SUM(CASE WHEN diverted = 1 THEN 1 ELSE 0 END) AS diverted,
        SUM(CASE WHEN arrival_delay IS NULL THEN 1 ELSE 0 END)
            AS missing_arrival_delay,
        SUM(CASE WHEN arrival_delay > 15 THEN 1 ELSE 0 END)
            AS delayed_over_15_min
    FROM flights
""").show()

spark.stop()
