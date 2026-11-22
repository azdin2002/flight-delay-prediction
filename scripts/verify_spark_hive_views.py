from pyspark.sql import SparkSession

WAREHOUSE = "hdfs://namenode:9000/warehouse/tablespace/managed/hive"

spark = (
    SparkSession.builder
    .appName("Verify-Spark-Hive-Views")
    .config("spark.sql.catalogImplementation", "hive")
    .config("spark.sql.hive.metastore.version", "4.1.0")
    .config("spark.sql.hive.metastore.jars", "maven")
    .config("spark.sql.warehouse.dir", WAREHOUSE)
    .enableHiveSupport()
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

expected = {
    "airlines": 14,
    "airports": 322,
    "airport_id_mapping": 307,
    "bts_airport_reference": 20298,
    "flights": 5819079,
}

print("\n===== SPARK - REMOTE HIVE METASTORE VERIFICATION =====")

failed = False

try:
    spark.sql("USE flight_delay")

    for table, expected_count in expected.items():
        actual_count = spark.table(f"flight_delay.{table}").count()
        status = "PASS" if actual_count == expected_count else "FAIL"

        print(
            f"{table}: expected={expected_count:,}, "
            f"actual={actual_count:,} [{status}]",
            flush=True,
        )

        if actual_count != expected_count:
            failed = True

    print("\n===== VERIFICATION RESULT =====")
    print("FAILED" if failed else "ALL FIVE VIEWS VERIFIED")

finally:
    spark.stop()

if failed:
    raise SystemExit(1)
