from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("InspectRawAirports")
    .enableHiveSupport()
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")
spark.sql("USE flight_delay")

print("===== TABLE DEFINITION =====")
spark.sql("SHOW CREATE TABLE raw_airports AS SERDE").show(truncate=False)

print("===== TABLE LOCATION =====")
spark.sql("DESCRIBE FORMATTED raw_airports").show(40, truncate=False)

spark.stop()
