-- Prepared external-table registration for Parquet outputs written beneath
-- hdfs://namenode:9000/flight-delay/analytics. Execute only after the KPI
-- outputs have been built and validated. This file is intentionally not run
-- by the Python job; Hive Metastore DDL requires a separate approved action.

CREATE EXTERNAL TABLE flight_delay.kpi_airline (
  airline STRING, total_flights BIGINT, eligible_flights BIGINT,
  delayed_flights BIGINT, non_delayed_flights BIGINT,
  cancelled_flights BIGINT, diverted_flights BIGINT,
  missing_arrival_delay_flights BIGINT, delay_rate_pct DOUBLE,
  cancellation_rate_pct DOUBLE, diversion_rate_pct DOUBLE,
  avg_arrival_delay_minutes DOUBLE, avg_arrival_delay_eligible_flights BIGINT,
  avg_departure_delay_minutes DOUBLE, avg_departure_delay_eligible_flights BIGINT,
  missing_delay_quality_flights BIGINT, invalid_scheduled_time_flights BIGINT,
  invalid_flight_date_flights BIGINT, airline_name STRING
)
STORED AS PARQUET LOCATION 'hdfs://namenode:9000/flight-delay/analytics/kpi_airline';

CREATE EXTERNAL TABLE flight_delay.kpi_airport (
  airport_role STRING, airport_code STRING, airport_reference_found BOOLEAN,
  total_flights BIGINT, eligible_flights BIGINT, delayed_flights BIGINT,
  non_delayed_flights BIGINT, cancelled_flights BIGINT, diverted_flights BIGINT,
  missing_arrival_delay_flights BIGINT, delay_rate_pct DOUBLE,
  cancellation_rate_pct DOUBLE, diversion_rate_pct DOUBLE,
  avg_arrival_delay_minutes DOUBLE, avg_arrival_delay_eligible_flights BIGINT,
  avg_departure_delay_minutes DOUBLE, avg_departure_delay_eligible_flights BIGINT,
  missing_delay_quality_flights BIGINT, invalid_scheduled_time_flights BIGINT,
  invalid_flight_date_flights BIGINT, airport_id INT, airport_name STRING,
  city STRING, state STRING, country STRING, bts_airport_name STRING,
  bts_city_name STRING, bts_state_code STRING, bts_country_code STRING
)
STORED AS PARQUET LOCATION 'hdfs://namenode:9000/flight-delay/analytics/kpi_airport';

CREATE EXTERNAL TABLE flight_delay.kpi_monthly (
  year INT, month INT, total_flights BIGINT, eligible_flights BIGINT,
  delayed_flights BIGINT, non_delayed_flights BIGINT,
  cancelled_flights BIGINT, diverted_flights BIGINT,
  missing_arrival_delay_flights BIGINT, delay_rate_pct DOUBLE,
  cancellation_rate_pct DOUBLE, diversion_rate_pct DOUBLE,
  avg_arrival_delay_minutes DOUBLE, avg_arrival_delay_eligible_flights BIGINT,
  avg_departure_delay_minutes DOUBLE, avg_departure_delay_eligible_flights BIGINT,
  missing_delay_quality_flights BIGINT, invalid_scheduled_time_flights BIGINT,
  invalid_flight_date_flights BIGINT
)
STORED AS PARQUET LOCATION 'hdfs://namenode:9000/flight-delay/analytics/kpi_monthly';

CREATE EXTERNAL TABLE flight_delay.kpi_hour (
  scheduled_hour INT, total_flights BIGINT, eligible_flights BIGINT,
  delayed_flights BIGINT, non_delayed_flights BIGINT,
  cancelled_flights BIGINT, diverted_flights BIGINT,
  missing_arrival_delay_flights BIGINT, delay_rate_pct DOUBLE,
  cancellation_rate_pct DOUBLE, diversion_rate_pct DOUBLE,
  avg_arrival_delay_minutes DOUBLE, avg_arrival_delay_eligible_flights BIGINT,
  avg_departure_delay_minutes DOUBLE, avg_departure_delay_eligible_flights BIGINT,
  missing_delay_quality_flights BIGINT, invalid_scheduled_time_flights BIGINT,
  invalid_flight_date_flights BIGINT
)
STORED AS PARQUET LOCATION 'hdfs://namenode:9000/flight-delay/analytics/kpi_hour';

CREATE EXTERNAL TABLE flight_delay.kpi_causes (
  cause STRING, flights_with_reported_value BIGINT,
  flights_with_positive_minutes BIGINT, cause_delay_minutes BIGINT,
  total_flights BIGINT, eligible_flights BIGINT, delayed_eligible_flights BIGINT,
  flights_with_reported_cause_information BIGINT,
  flights_missing_all_cause_information BIGINT,
  flights_with_zero_reported_causes BIGINT,
  flights_with_positive_cause BIGINT, all_cause_minutes BIGINT,
  cause_minute_contribution_pct DOUBLE
)
STORED AS PARQUET LOCATION 'hdfs://namenode:9000/flight-delay/analytics/kpi_causes';
