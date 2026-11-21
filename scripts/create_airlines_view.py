from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("CreateAirlinesView")
    .enableHiveSupport()
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")
spark.sql("USE flight_delay")

spark.sql("""
    CREATE OR REPLACE VIEW airlines AS
    SELECT
        iata_code,
        airline
    FROM raw_airlines
    WHERE UPPER(iata_code) <> 'IATA_CODE'
""")

print("===== CLEAN AIRLINES DATA =====")
spark.sql("SELECT * FROM airlines ORDER BY iata_code").show(20, truncate=False)

print("===== AIRLINES COUNT =====")
print(spark.sql("SELECT COUNT(*) FROM airlines").first()[0])

spark.stop()
