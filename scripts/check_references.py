
import pandas as pd
from pathlib import Path

DATA_DIR = Path("data/raw")

flights = pd.read_csv(DATA_DIR / "flights.csv", low_memory=False)
airlines = pd.read_csv(DATA_DIR / "airlines.csv")
airports = pd.read_csv(DATA_DIR / "airports.csv")

airline_codes = set(airlines["IATA_CODE"].dropna())
airport_codes = set(airports["IATA_CODE"].dropna())

print("=" * 55)
print("REFERENCE INTEGRITY CHECK")
print("=" * 55)

invalid_airlines = ~flights["AIRLINE"].isin(airline_codes)
invalid_origins = ~flights["ORIGIN_AIRPORT"].isin(airport_codes)
invalid_destinations = ~flights["DESTINATION_AIRPORT"].isin(airport_codes)

print(f"\nInvalid airline references: {invalid_airlines.sum():,}")
print(f"Invalid origin airports: {invalid_origins.sum():,}")
print(f"Invalid destination airports: {invalid_destinations.sum():,}")

print("\nUnique airline codes in flights:", flights["AIRLINE"].nunique())
print("Unique origin airport codes:", flights["ORIGIN_AIRPORT"].nunique())
print("Unique destination airport codes:", flights["DESTINATION_AIRPORT"].nunique())

print("\nReference integrity check completed.")
