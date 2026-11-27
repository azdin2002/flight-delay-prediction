CREATE EXTERNAL TABLE IF NOT EXISTS flight_delay.kpi_model_airline_month (
  year INT,
  month INT,
  airline STRING,
  actual_flights BIGINT,
  actual_delayed_flights BIGINT,
  actual_delay_rate DOUBLE,
  predicted_flights BIGINT,
  predicted_delayed_flights BIGINT,
  predicted_delay_rate DOUBLE,
  threshold DOUBLE,
  model_version STRING
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/flight-delay/analytics/kpi_model_airline_month';
