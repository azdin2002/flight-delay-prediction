import sys
from pathlib import Path

from pyspark.sql import SparkSession

# spark-submit puts scripts/ on sys.path; add the repo root for shared jobs/.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from jobs.common.ddl_flights import flights_view_create_sql

DATABASE = "flight_delay"
RAW_TABLE = "raw_flights"
VIEW = "flights"

spark = (
    SparkSession.builder
    .appName("CreateCleanFlightsView")
    .enableHiveSupport()
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")
spark.sql(f"USE {DATABASE}")
spark.sql(flights_view_create_sql(DATABASE, VIEW, RAW_TABLE))

print("===== CLEAN FLIGHTS SAMPLE =====")
spark.sql(f"SELECT * FROM {DATABASE}.{VIEW} LIMIT 5").show(truncate=False)

print("===== FLIGHTS SCHEMA =====")
spark.sql(f"DESCRIBE {DATABASE}.{VIEW}").show(40, truncate=False)

spark.stop()
