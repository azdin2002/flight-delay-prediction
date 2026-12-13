import sys
from pathlib import Path

from pyspark.sql import SparkSession

# spark-submit puts scripts/ on sys.path; add the repo root for shared jobs/.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from jobs.common.ddl_flights import flights_view_create_sql, raw_flights_create_sql

DATABASE = "flight_delay_demo"
RAW_TABLE = "raw_flights_demo"
VIEW = "flights_demo"
LOCATION = "hdfs://namenode:9000/flight-delay/demo/raw/flights"

spark = (
    SparkSession.builder
    .appName("CreateDemoFlightsTable")
    .enableHiveSupport()
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")
spark.sql(f"CREATE DATABASE IF NOT EXISTS {DATABASE}")
spark.sql(raw_flights_create_sql(DATABASE, RAW_TABLE, LOCATION))
spark.sql(flights_view_create_sql(DATABASE, VIEW, RAW_TABLE))

print("===== DEMO RAW FLIGHTS TABLE CREATED =====")
spark.sql(f"DESCRIBE {DATABASE}.{RAW_TABLE}").show(40, truncate=False)
print("===== DEMO CLEAN VIEW CREATED =====")
spark.sql(f"DESCRIBE {DATABASE}.{VIEW}").show(40, truncate=False)

spark.stop()
