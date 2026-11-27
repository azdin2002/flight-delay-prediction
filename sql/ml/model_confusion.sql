CREATE EXTERNAL TABLE IF NOT EXISTS flight_delay.model_confusion (
  fn BIGINT,
  fp BIGINT,
  model STRING,
  split STRING,
  tn BIGINT,
  tp BIGINT
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/flight-delay/analytics/model_confusion';
