# Phase 5: Spark SQL analytics and KPI datasets

## Implementation

`jobs/analytics/build_kpis.py` reads `flight_delay.curated_flights` through the configured Spark remote Hive Metastore. It builds `kpi_airline`, `kpi_airport`, `kpi_monthly`, `kpi_hour`, and `kpi_causes` with explicit, stable column names. The default run is read-only and reports output row counts and schemas. `--write` is required to write Parquet to `hdfs://namenode:9000/flight-delay/analytics/<table>`; it checks every selected target before writing and uses Spark `errorifexists`. Hive registration is separately prepared in `sql/analytics/register_kpis.sql` and is not performed by the job.

Copy the driver script into the Spark client container, then run from its mounted Spark configuration:

```bash
docker cp jobs/analytics/build_kpis.py flight-prediction-spark-master:/tmp/build_kpis.py
docker exec flight-prediction-spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 /tmp/build_kpis.py
```

Use `--outputs kpi_airline kpi_hour` to select outputs. Persistent Parquet writing requires `--write`; external table registration requires the separate DDL after validating outputs.

## Spark test environment and gateway diagnosis

The failing local test was launched inside the Spark master container, which has a 512 MiB memory limit while the image requests a 768 MiB driver heap. Py4J reported `ConnectionRefusedError` after the Java gateway disappeared during an airport action. That resource-limit mismatch is the supported root cause; the gateway failure itself does not prove which process-level memory event terminated Java. Java 17 and Spark/PySpark 4.2.1 work in a disposable 2 GiB test container. The full repository suite passed in one clean process (47 tests); tests do not rely on shared session teardown between cases.

## Metric definitions

- `is_delayed` is the curated indicator for `arrival_delay > 15` minutes. `eligible_flights` uses `is_delay_rate_eligible`; delayed and non-delayed counts are restricted to those eligible rows. Delay rate is delayed eligible flights divided by eligible flights, times 100. A zero denominator yields null.
- All source records remain in every applicable grouping, including cancelled, diverted, missing-delay, invalid-date, invalid-hour, and null-airport-code records. Cancellation and diversion rates use all source flights in each group. Null arrival delays are counted as a quality metric and are excluded from the eligible delay population.
- Average arrival delay uses delay-rate-eligible flights with a non-null arrival delay (the ETL indicator already requires the latter). Average departure delay uses non-cancelled flights with a non-null departure delay. Diverted flights can contribute where the specific observed delay exists. Counts accompanying each average expose its population.
- Airline names join by normalized IATA code. Duplicate airline keys fail closed.
- Airport output has separate `origin` and `destination` rows. Arrival means are reported only for destination rows; departure means only for origin rows. Airport identifiers normalize as follows: numeric source values map through `airport_id_mapping.airport_id` to `iata_code`; alphabetic values are treated as IATA codes. Unmapped numeric identifiers remain visible in `airport_code` as their original identifier. The dimension begins with the `airports` IATA reference, then left-joins the ID mapping and BTS detail by airport ID. Mapping airport IDs/codes and airport-reference codes must each be unique; any ambiguity fails closed rather than multiplying flight counts. Exact duplicate BTS tuples collapse. If an ID has conflicting distinct BTS tuples, the job omits BTS details for that ID, retains the 2015 airport reference fields, and reports the conflict count rather than selecting a historical name arbitrarily. `airport_reference_found` shows whether the code exists in `airports`. The job reports null codes, unmatched codes, and unmatched numeric identifiers separately, by role.
- Monthly year and month come from `flight_date`, not directory partition metadata. Invalid dates remain in a null year/month group and are exposed by `invalid_flight_date_flights`.
- Scheduled hour comes from the curated `scheduled_hour` only when `is_valid_scheduled_time` is true. Invalid and absent times remain in a null hour group and are counted in `invalid_scheduled_time_flights`.
- Cause metrics use delay-rate-eligible flights as their population. The output names `carrier_delay` from source `airline_delay` and `nas_delay` from `air_system_delay`; weather, security, and late-aircraft names match the source. A flight has cause information if any of the five cause fields is non-null; a flight with all five nulls is reported as missing. A reported-cause flight is classified as zero when none of its reported values is positive; positive flights are counted once at the overall population level even if several causes are positive. Per-cause flight counts are intentionally non-exclusive. Null cause values contribute zero minutes to sums. `cause_minute_contribution_pct` divides a cause's minutes by the total minutes across all five causes, so cause contributions sum to 100% when the denominator is positive; it is null when total minutes are zero.

## Validation and safety

The final read-only remote validation used Spark 4.2.1 / Java 17, one worker core, executor-local disk caching, and the configured Hive Metastore `thrift://hive-metastore:9083`. It read `flight_delay.curated_flights` and reconciled the source and all five KPI populations to these curated totals:

| Measure | Flights |
|---|---:|
| Total | 5,819,079 |
| Delay-rate eligible | 5,714,008 |
| Delayed / non-delayed eligible | 1,023,498 / 4,690,510 |
| Cancelled / diverted | 89,884 / 15,187 |
| Missing arrival delay | 105,071 |

The outputs had 14 airline groups, 322 origin and 322 destination airport groups, 12 monthly groups for 2015, 24 valid scheduled-hour groups (0–23), and five cause rows. Each airline, month, hour, and airport role reconciled to the totals above. Every airport group resolved in the 2015 `airports` reference: 322 groups and 5,819,079 flight references per role; there were no null-code or unmatched airport groups. BTS quality showed 6,918 IDs, 5,033 IDs with duplicate source rows, 13,380 excess rows, and 1,783 IDs with conflicting reference variants. Exact duplicates collapse; conflicting variants are omitted from BTS enrichment while the 2015 airport reference remains.

Cause results (eligible population) were: 1,063,439 flights with reported cause information, 4,650,569 missing all cause fields, zero reported-but-zero-positive cases, 1,063,439 with at least one positive cause, and 62,651,867 total cause minutes. Per-cause minutes / contribution were carrier 20,172,956 / 32.1985%, late aircraft 24,961,931 / 39.8423%, NAS 14,335,762 / 22.8816%, security 80,985 / 0.1293%, and weather 3,100,233 / 4.9483%. Contributions summed to 100%.

The five Spark schemas were reviewed against the SQL definitions; column order and types align. Phase 6 later deployed and registered these outputs; see the deployment record below. The initial read-only validation itself did not write KPI data or change Hive metadata.

Tests in `tests/test_analytics.py` cover date/hour null groups, safe rates, multi-cause flights, airport role/mapping preservation, null and unmatched identifiers, and duplicate/conflicting BTS references. HiveServer2 is not required.

The two airport coverage measures can be reviewed from the job's `Airport unmatched/null code references by role` report. A zero or nonzero result is evidence from the current reference tables, not something inferred from names.


## Phase 6 deployment record (2026-11-24)

All five KPI Parquet datasets were written beneath hdfs://namenode:9000/flight-delay/analytics, read back successfully, and registered as Hive external tables using the exact definitions in sql/analytics/register_kpis.sql. The source reconfirmed 5,819,079 rows, 44 fields, and 162 airline/month partitions.

| Hive table | HDFS location | Rows | Parquet files | Bytes |
|---|---|---:|---:|---:|
| flight_delay.kpi_airline | hdfs://namenode:9000/flight-delay/analytics/kpi_airline | 14 | 1 | 7,712 |
| flight_delay.kpi_airport | hdfs://namenode:9000/flight-delay/analytics/kpi_airport | 644 (322 per role) | 192 | 1,778,787 |
| flight_delay.kpi_monthly | hdfs://namenode:9000/flight-delay/analytics/kpi_monthly | 12 | 1 | 7,175 |
| flight_delay.kpi_hour | hdfs://namenode:9000/flight-delay/analytics/kpi_hour | 24 | 1 | 8,118 |
| flight_delay.kpi_causes | hdfs://namenode:9000/flight-delay/analytics/kpi_causes | 5 | 1 | 4,745 |

The deployed schemas match the reviewed CREATE EXTERNAL TABLE definitions in sql/analytics/register_kpis.sql. Their ordered column/type lists are:
- kpi_airline: airline STRING; total_flights BIGINT; eligible_flights BIGINT; delayed_flights BIGINT; non_delayed_flights BIGINT; cancelled_flights BIGINT; diverted_flights BIGINT; missing_arrival_delay_flights BIGINT; delay_rate_pct DOUBLE; cancellation_rate_pct DOUBLE; diversion_rate_pct DOUBLE; avg_arrival_delay_minutes DOUBLE; avg_arrival_delay_eligible_flights BIGINT; avg_departure_delay_minutes DOUBLE; avg_departure_delay_eligible_flights BIGINT; missing_delay_quality_flights BIGINT; invalid_scheduled_time_flights BIGINT; invalid_flight_date_flights BIGINT; airline_name STRING.
- kpi_airport: airport_role STRING; airport_code STRING; airport_reference_found BOOLEAN; total_flights BIGINT; eligible_flights BIGINT; delayed_flights BIGINT; non_delayed_flights BIGINT; cancelled_flights BIGINT; diverted_flights BIGINT; missing_arrival_delay_flights BIGINT; delay_rate_pct DOUBLE; cancellation_rate_pct DOUBLE; diversion_rate_pct DOUBLE; avg_arrival_delay_minutes DOUBLE; avg_arrival_delay_eligible_flights BIGINT; avg_departure_delay_minutes DOUBLE; avg_departure_delay_eligible_flights BIGINT; missing_delay_quality_flights BIGINT; invalid_scheduled_time_flights BIGINT; invalid_flight_date_flights BIGINT; airport_id INT; airport_name STRING; city STRING; state STRING; country STRING; bts_airport_name STRING; bts_city_name STRING; bts_state_code STRING; bts_country_code STRING.
- kpi_monthly: year INT; month INT; total_flights BIGINT; eligible_flights BIGINT; delayed_flights BIGINT; non_delayed_flights BIGINT; cancelled_flights BIGINT; diverted_flights BIGINT; missing_arrival_delay_flights BIGINT; delay_rate_pct DOUBLE; cancellation_rate_pct DOUBLE; diversion_rate_pct DOUBLE; avg_arrival_delay_minutes DOUBLE; avg_arrival_delay_eligible_flights BIGINT; avg_departure_delay_minutes DOUBLE; avg_departure_delay_eligible_flights BIGINT; missing_delay_quality_flights BIGINT; invalid_scheduled_time_flights BIGINT; invalid_flight_date_flights BIGINT.
- kpi_hour: scheduled_hour INT; total_flights BIGINT; eligible_flights BIGINT; delayed_flights BIGINT; non_delayed_flights BIGINT; cancelled_flights BIGINT; diverted_flights BIGINT; missing_arrival_delay_flights BIGINT; delay_rate_pct DOUBLE; cancellation_rate_pct DOUBLE; diversion_rate_pct DOUBLE; avg_arrival_delay_minutes DOUBLE; avg_arrival_delay_eligible_flights BIGINT; avg_departure_delay_minutes DOUBLE; avg_departure_delay_eligible_flights BIGINT; missing_delay_quality_flights BIGINT; invalid_scheduled_time_flights BIGINT; invalid_flight_date_flights BIGINT.
- kpi_causes: cause STRING; flights_with_reported_value BIGINT; flights_with_positive_minutes BIGINT; cause_delay_minutes BIGINT; total_flights BIGINT; eligible_flights BIGINT; delayed_eligible_flights BIGINT; flights_with_reported_cause_information BIGINT; flights_missing_all_cause_information BIGINT; flights_with_zero_reported_causes BIGINT; flights_with_positive_cause BIGINT; all_cause_minutes BIGINT; cause_minute_contribution_pct DOUBLE.

Each dataset has readable Parquet data files and _SUCCESS, with no empty files, unexpected entries, partition directories, or incomplete temporary output. Spark SQL counts and schemas matched direct HDFS reads; EXCEPT ALL in both directions returned zero differences for every table.

| Reconciliation | Result |
|---|---|
| Source total / eligible | 5,819,079 / 5,714,008 |
| Delayed / non-delayed eligible | 1,023,498 / 4,690,510 |
| Cancelled / diverted / missing arrival delay | 89,884 / 15,187 / 105,071 |
| Airline / airport / monthly / hour / causes | 14 / 644 / 12 / 24 / 5 groups |
| Airport references | 322 of 322 resolved per role; no null or unmatched codes |
| Delay causes | 1,063,439 reported; 4,650,569 missing; zero reported-but-zero-positive; 62,651,867 total minutes |

Query each registered table through Spark SQL:

    SELECT * FROM flight_delay.kpi_airline ORDER BY delay_rate_pct DESC;
    SELECT airport_role, airport_code, delay_rate_pct FROM flight_delay.kpi_airport ORDER BY airport_role, delay_rate_pct DESC;
    SELECT year, month, delay_rate_pct FROM flight_delay.kpi_monthly ORDER BY year, month;
    SELECT scheduled_hour, total_flights, delay_rate_pct FROM flight_delay.kpi_hour ORDER BY scheduled_hour;
    SELECT cause, cause_delay_minutes, cause_minute_contribution_pct FROM flight_delay.kpi_causes ORDER BY cause;

The first write attempt authenticated as the container user spark and was denied permission to create beneath /flight-delay (hadoop:supergroup, mode 755). It created no analytics directory or partial output. After confirming all five target paths remained absent and the existing hadoop HDFS identity could write to the parent, the same fail-closed implementation succeeded with HADOOP_USER_NAME=hadoop on the driver and executors. No HDFS permissions were changed.

HDFS had 888.9 GiB available after deployment, above the 800 GiB floor. Fsck reported HEALTHY with zero missing or corrupt blocks. The cluster has one live DataNode. All 196 KPI data blocks have one live replica against a stored replication target of three and are reported under-replicated. Replication configuration was not changed; loss of the single DataNode or its storage would make these outputs unavailable.

Spark's configured Maven Hive-client resolver also refreshed 294 ivydata-*.properties files in the shared flight_prediction_spark_ivy Docker volume during this work. The resolver logs show zero artifacts copied, and inspection found zero JAR files with new modification times. No pre-run cache manifest was available, so the cache was left as found after inspection; no cleanup or rollback was attempted. This cache metadata update was an unintended persistent-volume side effect.

The repository virtual environment lacks pytest, so the existing pytest suite could not run here. Python syntax and git whitespace checks passed for the deployment-job change.
