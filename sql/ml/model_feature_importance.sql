CREATE EXTERNAL TABLE IF NOT EXISTS flight_delay.model_feature_importance (
  aggregation STRING,
  feature STRING,
  importance DOUBLE
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/flight-delay/analytics/model_feature_importance';
