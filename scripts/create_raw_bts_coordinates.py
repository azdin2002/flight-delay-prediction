from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("CreateRawBtsCoordinates")
    .enableHiveSupport()
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")
spark.sql("USE flight_delay")

spark.sql("""
    CREATE EXTERNAL TABLE IF NOT EXISTS raw_bts_coordinates (
        airport_id STRING,
        airport STRING,
        display_airport_name STRING,
        display_airport_city_name_full STRING,
        airport_country_code_iso STRING,
        airport_state_name STRING,
        airport_state_code STRING
    )
    ROW FORMAT SERDE
        'org.apache.hadoop.hive.serde2.OpenCSVSerde'
    WITH SERDEPROPERTIES (
        'separatorChar' = ',',
        'quoteChar' = '"',
        'escapeChar' = '\\\\'
    )
    STORED AS TEXTFILE
    LOCATION 'hdfs://namenode:9000/flight-delay/reference/bts_master_coordinate'
    TBLPROPERTIES ('skip.header.line.count' = '1')
""")

print("===== BTS RAW SAMPLE =====")
spark.sql("SELECT * FROM raw_bts_coordinates LIMIT 5").show(truncate=False)

print("===== BTS RAW COUNT =====")
print(spark.sql("SELECT COUNT(*) FROM raw_bts_coordinates").first()[0])

spark.stop()
