CREATE EXTERNAL TABLE IF NOT EXISTS flight_delay.model_comparison (
  model STRING,
  configuration STRING,
  split STRING,
  rows BIGINT,
  roc_auc DOUBLE,
  pr_auc DOUBLE,
  precision DOUBLE,
  recall DOUBLE,
  f1 DOUBLE,
  threshold DOUBLE,
  is_selected BOOLEAN
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/flight-delay/analytics/model_comparison';
