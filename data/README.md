# Data

- `raw/` (git-ignored): place the Kaggle "2015 Flight Delays and Cancellations" CSV files here: `flights.csv`, `airlines.csv`, `airports.csv`. The Airflow DAG checks them and uploads them to HDFS (`/flight-delay/raw`).
- `reference/`: small airport reference files kept in Git, byte-identical (marked `-text` in `.gitattributes`).
