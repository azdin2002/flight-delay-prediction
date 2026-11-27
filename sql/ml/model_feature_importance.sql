CREATE EXTERNAL TABLE IF NOT EXISTS flight_delay.model_feature_importance (
  feature STRING,
  importance DOUBLE,
  aggregation STRING
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/flight-delay/analytics/model_feature_importance';
