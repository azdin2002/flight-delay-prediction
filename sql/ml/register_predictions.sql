-- Reviewed DDL only. Do not execute without separate Hive approval.
-- Create intentionally has no IF NOT EXISTS: inspect an existing table and
-- its location before any manual deployment; never silently accept a mismatch.
CREATE EXTERNAL TABLE flight_delay.arrival_delay_predictions (
  source_record_id STRING,
  flight_date DATE,
  scheduled_departure INT,
  airline STRING,
  flight_number INT,
  tail_number STRING,
  origin_airport STRING,
  destination_airport STRING,
  predicted_is_delayed INT,
  delay_probability DOUBLE,
  threshold DOUBLE,
  prediction_timestamp TIMESTAMP
)
PARTITIONED BY (
  batch_id STRING,
  model_version STRING,
  flight_year INT,
  flight_month INT
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/flight-delay/predictions/arrival_delay'
TBLPROPERTIES ('external.table.purge'='false');

-- Validated batches only. Generate explicit ALTER TABLE ADD PARTITION
-- statements from jobs.ml.hive_predictions using each validated batch
-- manifest. Do not use MSCK REPAIR TABLE.

-- Validation queries to run after separately approved registration:
-- SELECT COUNT(*) FROM flight_delay.arrival_delay_predictions;
-- SELECT batch_id, COUNT(*) FROM flight_delay.arrival_delay_predictions GROUP BY batch_id;
-- SELECT model_version, COUNT(*) FROM flight_delay.arrival_delay_predictions GROUP BY model_version;
-- SELECT flight_year, flight_month, COUNT(*) FROM flight_delay.arrival_delay_predictions GROUP BY flight_year, flight_month;
-- SELECT COUNT(*) FROM flight_delay.arrival_delay_predictions
--   WHERE source_record_id IS NULL OR predicted_is_delayed IS NULL
--      OR delay_probability IS NULL OR threshold IS NULL;
-- SELECT COUNT(*) FROM flight_delay.arrival_delay_predictions
--   WHERE delay_probability < 0 OR delay_probability > 1 OR threshold <> 0.45;
-- SELECT batch_id, model_version, source_record_id, COUNT(*) AS copies
--   FROM flight_delay.arrival_delay_predictions
--   GROUP BY batch_id, model_version, source_record_id HAVING COUNT(*) > 1;
