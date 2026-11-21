from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("CheckHiveMetastore") \
    .enableHiveSupport() \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("===== EXISTING HIVE DATABASES =====")
spark.sql("SHOW DATABASES").show(truncate=False)

print("===== HIVE CONNECTION SUCCESS =====")

spark.stop()
