from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("CreateRawAirlinesTable")
    .enableHiveSupport()
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

spark.sql("USE flight_delay")

spark.sql("""
    CREATE EXTERNAL TABLE IF NOT EXISTS raw_airlines (
        iata_code STRING,
        airline STRING
    )
    ROW FORMAT SERDE
        'org.apache.hadoop.hive.serde2.OpenCSVSerde'
    WITH SERDEPROPERTIES (
        'separatorChar' = ',',
        'quoteChar' = '"',
        'escapeChar' = '\\\\'
    )
    STORED AS TEXTFILE
    LOCATION 'hdfs://namenode:9000/flight-delay/raw/airlines'
    TBLPROPERTIES (
        'skip.header.line.count' = '1'
    )
""")

print("===== RAW AIRLINES TABLE =====")
spark.sql("DESCRIBE FORMATTED raw_airlines").show(40, truncate=False)

print("===== AIRLINES DATA =====")
spark.sql("SELECT * FROM raw_airlines LIMIT 10").show(truncate=False)

print("===== AIRLINES COUNT =====")
print(spark.sql("SELECT COUNT(*) FROM raw_airlines").first()[0])

spark.stop()
