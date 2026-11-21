import sys
import logging
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("InspectFlightsDataset").getOrCreate()

spark.sparkContext.setLogLevel("ERROR")
logging.getLogger("py4j").setLevel(logging.ERROR)

df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("hdfs://namenode:9000/flight-delay/raw/flights/flights.csv")
)

print("\n===== DATASET SCHEMA =====")
df.printSchema()

print("\n===== COLUMN COUNT =====")
print(len(df.columns))

print("\n===== FIRST 5 ROWS =====")
df.show(5, truncate=False)

print("\n===== TOTAL ROW COUNT =====")
print(df.count())

spark.stop()
