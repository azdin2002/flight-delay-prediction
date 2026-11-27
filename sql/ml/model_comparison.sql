CREATE EXTERNAL TABLE IF NOT EXISTS flight_delay.model_comparison (
  configuration STRING,
  f1 DOUBLE,
  is_selected BOOLEAN,
  model STRING,
  pr_auc DOUBLE,
  precision DOUBLE,
  recall DOUBLE,
  roc_auc DOUBLE,
  rows BIGINT,
  split STRING,
  threshold DOUBLE
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/flight-delay/analytics/model_comparison';
