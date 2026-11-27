CREATE EXTERNAL TABLE IF NOT EXISTS flight_delay.model_predictions_test (
  year INT,
  month INT,
  day INT,
  airline STRING,
  flight_number INT,
  origin_airport STRING,
  destination_airport STRING,
  scheduled_departure INT,
  label INT,
  probability DOUBLE,
  prediction INT,
  threshold DOUBLE,
  model_version STRING
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/flight-delay/analytics/model_predictions_test';
