
import pandas as pd
from pathlib import Path

DATA_DIR = Path("data/raw")

print("=" * 60)
print("FLIGHT DELAY DATASET - QUALITY AUDIT")
print("=" * 60)

# 1. Load reference datasets
airlines = pd.read_csv(DATA_DIR / "airlines.csv")
airports = pd.read_csv(DATA_DIR / "airports.csv")

print("\n[1] REFERENCE DATASETS")
print(f"Airlines: {len(airlines)}")
print(f"Airports: {len(airports)}")

# 2. Load flights dataset
flights = pd.read_csv(
    DATA_DIR / "flights.csv",
    low_memory=False
)

print("\n[2] FLIGHTS DATASET")
print(f"Rows: {len(flights):,}")
print(f"Columns: {len(flights.columns)}")
print(f"Date range: {flights['YEAR'].min()}-{flights['MONTH'].min():02d} "
      f"to {flights['YEAR'].max()}-{flights['MONTH'].max():02d}")

# 3. Missing values
print("\n[3] MISSING VALUES - TOP 15")
missing = flights.isnull().sum().sort_values(ascending=False)
missing = missing[missing > 0].head(15)
print(missing.to_string())

# 4. Duplicate rows
print("\n[4] DUPLICATE ROWS")
print(f"Exact duplicates: {flights.duplicated().sum():,}")

# 5. Flight status
print("\n[5] FLIGHT STATUS")
print(f"Cancelled flights: {flights['CANCELLED'].sum():,.0f}")
print(f"Diverted flights: {flights['DIVERTED'].sum():,.0f}")

# 6. Airline distribution
print("\n[6] FLIGHTS BY AIRLINE")
print(flights["AIRLINE"].value_counts().to_string())

# 7. Arrival delay statistics
print("\n[7] ARRIVAL DELAY")
print(flights["ARRIVAL_DELAY"].describe().round(2).to_string())

print("\n" + "=" * 60)
print("AUDIT COMPLETED")
print("=" * 60)
