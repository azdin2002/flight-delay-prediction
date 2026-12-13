-- Registration for the Parquet output of jobs/etl/transform_flights.py.
-- Execute only after the ETL output path is complete and no table exists.
CREATE EXTERNAL TABLE flight_delay.curated_flights (
  year INT,
  day INT,
  day_of_week INT,
  flight_number INT,
  tail_number STRING,
  origin_airport STRING,
  destination_airport STRING,
  scheduled_departure INT,
  departure_time INT,
  departure_delay INT,
  taxi_out INT,
  wheels_off INT,
  scheduled_time INT,
  elapsed_time INT,
  air_time INT,
  distance INT,
  wheels_on INT,
  taxi_in INT,
  scheduled_arrival INT,
  arrival_time INT,
  arrival_delay INT,
  diverted INT,
  cancelled INT,
  cancellation_reason STRING,
  air_system_delay INT,
  security_delay INT,
  airline_delay INT,
  late_aircraft_delay INT,
  weather_delay INT,
  invalid_numeric_fields ARRAY<STRING>,
  invalid_numeric_field_count INT,
  has_invalid_numeric_fields BOOLEAN,
  flight_date DATE,
  is_valid_flight_date BOOLEAN,
  is_valid_scheduled_time BOOLEAN,
  scheduled_hour INT,
  scheduled_minute INT,
  has_valid_arrival_delay BOOLEAN,
  is_delay_rate_eligible BOOLEAN,
  is_delayed INT,
  is_valid_ml_predictors BOOLEAN,
  is_ml_eligible BOOLEAN
)
PARTITIONED BY (
  airline STRING,
  month INT
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/flight-delay/processed/flights_partitioned/';

MSCK REPAIR TABLE flight_delay.curated_flights;
