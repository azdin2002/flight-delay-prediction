import sys
from pathlib import Path

from pyspark.sql import SparkSession

# spark-submit puts scripts/ on sys.path; add the repo root for shared jobs/.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from jobs.common.ddl_flights import raw_flights_create_sql

DATABASE = "flight_delay"
TABLE = "raw_flights"
LOCATION = "hdfs://namenode:9000/flight-delay/raw/flights"

spark = (
    SparkSession.builder
    .appName("CreateRawFlightsTable")
    .enableHiveSupport()
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")
spark.sql(f"USE {DATABASE}")
spark.sql(raw_flights_create_sql(DATABASE, TABLE, LOCATION))

print("===== RAW FLIGHTS TABLE CREATED =====")
spark.sql(f"DESCRIBE {DATABASE}.{TABLE}").show(40, truncate=False)

print("===== FIRST 5 FLIGHTS =====")
spark.sql(f"SELECT * FROM {DATABASE}.{TABLE} LIMIT 5").show(truncate=False)

spark.stop()
