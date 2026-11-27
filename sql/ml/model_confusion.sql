CREATE EXTERNAL TABLE IF NOT EXISTS flight_delay.model_confusion (
  split STRING,
  model STRING,
  tn BIGINT,
  fp BIGINT,
  fn BIGINT,
  tp BIGINT
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/flight-delay/analytics/model_confusion';
