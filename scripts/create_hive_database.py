from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("CreateFlightDelayDatabase")
    .enableHiveSupport()
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

spark.sql("""
    CREATE DATABASE IF NOT EXISTS flight_delay
    COMMENT 'Flight Delay Prediction project database'
""")

print("===== DATABASE CREATED =====")
spark.sql("SHOW DATABASES").show(truncate=False)

spark.stop()
