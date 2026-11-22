from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Verify-Spark-Hive-Views")
    .enableHiveSupport()
    .getOrCreate()
)

spark.sql("USE flight_delay")

expected = {
    "airlines": 14,
    "airports": 322,
    "airport_id_mapping": 307,
    "bts_airport_reference": 20298,
    "flights": 5819079,
}

print("\n===== SPARK - HIVE VIEW VERIFICATION =====")

failed = False

for table, expected_count in expected.items():
    actual_count = spark.table(table).count()
    status = "PASS" if actual_count == expected_count else "FAIL"

    print(
        f"{table}: expected={expected_count:,}, "
        f"actual={actual_count:,} [{status}]"
    )

    if actual_count != expected_count:
        failed = True

print("\n===== VERIFICATION RESULT =====")
print("FAILED" if failed else "ALL FIVE VIEWS VERIFIED")

spark.stop()

if failed:
    raise SystemExit(1)
