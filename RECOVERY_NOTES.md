# Recovery notes

## 2026-11-22: Spark Ivy cache during diagnostics

Running the Spark SQL diagnostic from the Spark master triggered Maven/Ivy dependency resolution. A read-only inspection later found 294 `ivydata-*.properties` files in the mounted `flight_prediction_spark_ivy` volume with modification times between 14:59:06 and 14:59:27 UTC. No JAR files had modification times in that interval. There is no pre-run manifest, so it is not possible to tell which property files were newly added versus updated. The cache was not cleaned or rolled back.
