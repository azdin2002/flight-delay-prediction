from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("CreateRawAirportsTable")
    .enableHiveSupport()
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")
spark.sql("USE flight_delay")

spark.sql("""
    CREATE EXTERNAL TABLE IF NOT EXISTS raw_airports (
        iata_code STRING,
        airport STRING,
        city STRING,
        state STRING,
        country STRING,
        latitude STRING,
        longitude STRING
    )
    ROW FORMAT SERDE
        'org.apache.hadoop.hive.serde2.OpenCSVSerde'
    WITH SERDEPROPERTIES (
        'separatorChar' = ',',
        'quoteChar' = '"',
        'escapeChar' = '\\\\'
    )
    STORED AS TEXTFILE
    LOCATION 'hdfs://namenode:9000/flight-delay/raw/airports'
    TBLPROPERTIES ('skip.header.line.count' = '1')
""")

print("===== RAW AIRPORTS SAMPLE =====")
spark.sql("SELECT * FROM raw_airports LIMIT 5").show(truncate=False)

print("===== RAW AIRPORTS COUNT =====")
print(spark.sql("SELECT COUNT(*) FROM raw_airports").first()[0])

spark.stop()
