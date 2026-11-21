from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("VerifyHiveViews")
    .enableHiveSupport()
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")
spark.sql("USE flight_delay")

views = [
    "airlines",
    "airports",
    "airport_id_mapping",
    "bts_airport_reference",
    "flights",
]

print("\n===== CLEAN VIEW RECORD COUNTS =====")

for view in views:
    count = spark.sql(
        f"SELECT COUNT(*) FROM {view}"
    ).first()[0]

    print(f"{view}: {count:,}")

print("\n===== CSV HEADER VALIDATION =====")

checks = [
    ("airlines", "iata_code", "IATA_CODE"),
    ("airports", "iata_code", "IATA_CODE"),
    ("airport_id_mapping", "airport_id", "AIRPORT_ID"),
    ("bts_airport_reference", "airport_id", "AIRPORT_ID"),
    ("flights", "year", "YEAR"),
]

all_passed = True

for view, column, header in checks:
    count = spark.sql(f"""
        SELECT COUNT(*)
        FROM {view}
        WHERE UPPER(CAST({column} AS STRING)) = '{header}'
    """).first()[0]

    status = "PASS" if count == 0 else "FAIL"
    print(f"{view}: {status} (header rows: {count})")

    if count != 0:
        all_passed = False

print("\n===== FINAL RESULT =====")
print("ALL CHECKS PASSED" if all_passed else "VALIDATION FAILED")

spark.stop()

if not all_passed:
    raise SystemExit(1)
