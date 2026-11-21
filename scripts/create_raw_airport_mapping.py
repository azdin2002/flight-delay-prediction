from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("CreateRawAirportMapping")
    .enableHiveSupport()
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")
spark.sql("USE flight_delay")

spark.sql("""
    CREATE EXTERNAL TABLE IF NOT EXISTS raw_airport_id_mapping (
        airport_id STRING,
        iata_code STRING,
        origin_flights STRING,
        destination_flights STRING
    )
    ROW FORMAT SERDE
        'org.apache.hadoop.hive.serde2.OpenCSVSerde'
    WITH SERDEPROPERTIES (
        'separatorChar' = ',',
        'quoteChar' = '"',
        'escapeChar' = '\\\\'
    )
    STORED AS TEXTFILE
    LOCATION 'hdfs://namenode:9000/flight-delay/reference/airport_id_mapping'
    TBLPROPERTIES ('skip.header.line.count' = '1')
""")

print("===== RAW AIRPORT MAPPING =====")
spark.sql("SELECT * FROM raw_airport_id_mapping LIMIT 5").show(truncate=False)

print("===== RAW MAPPING COUNT =====")
print(spark.sql("SELECT COUNT(*) FROM raw_airport_id_mapping").first()[0])

spark.stop()
