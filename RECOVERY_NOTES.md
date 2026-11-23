# Recovery notes

## 2026-11-22: Spark Ivy cache during diagnostics

Running the Spark SQL diagnostic from the Spark master triggered Maven/Ivy dependency resolution. A read-only inspection later found 294 `ivydata-*.properties` files in the mounted `flight_prediction_spark_ivy` volume with modification times between 14:59:06 and 14:59:27 UTC. No JAR files had modification times in that interval. There is no pre-run manifest, so it is not possible to tell which property files were newly added versus updated. The cache was not cleaned or rolled back.

## TODO: Review Ivy cache consistency before Airflow integration

Inspect Ivy resolution for Spark master, worker, and the future Airflow driver. The current Compose master and worker mount the same `flight_prediction_spark_ivy` volume at `/opt/spark/.home/.ivy2.5.2`, while the project submission paths do not explicitly set `spark.jars.ivy`; they rely on Spark's default under the configured user home. Confirm whether each execution path should set `spark.jars.ivy` explicitly and whether a shared persistent cache is appropriate for the future Airflow runtime. Leave the existing cache untouched during that review.

## TODO: Evaluate idempotent output before Airflow integration

Keep `errorifexists` for the first curated staging write. Before Airflow integration, evaluate an idempotent rerun strategy using `mode("overwrite")` together with `spark.sql.sources.partitionOverwriteMode=dynamic`. Do not implement that strategy as part of the current keyed-repartitioning change.
