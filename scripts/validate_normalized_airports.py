
import pandas as pd
from pathlib import Path

DATA = Path("data")

# Load reference data
mapping = pd.read_csv(
    DATA / "reference/airport_id_mapping.csv",
    dtype=str
)

airports = pd.read_csv(
    DATA / "raw/airports.csv",
    dtype=str
)

# Load flight airport columns
flights = pd.read_csv(
    DATA / "raw/flights.csv",
    usecols=["ORIGIN_AIRPORT", "DESTINATION_AIRPORT"],
    dtype=str
)

id_to_iata = dict(
    zip(mapping["AIRPORT_ID"], mapping["IATA_CODE"])
)

valid_iata = set(airports["IATA_CODE"].dropna())

def normalize_airport(series):
    result = series.copy()

    numeric = series.str.fullmatch(r"\d+", na=False)
    result.loc[numeric] = series.loc[numeric].map(id_to_iata)

    return result

# Normalize airport identifiers
origin = normalize_airport(flights["ORIGIN_AIRPORT"])
destination = normalize_airport(flights["DESTINATION_AIRPORT"])

# Validate references
invalid_origin = origin.isna() | ~origin.isin(valid_iata)
invalid_destination = destination.isna() | ~destination.isin(valid_iata)

numeric_origin = flights["ORIGIN_AIRPORT"].str.fullmatch(
    r"\d+", na=False
)
numeric_destination = flights["DESTINATION_AIRPORT"].str.fullmatch(
    r"\d+", na=False
)

print("=" * 60)
print("FINAL AIRPORT INTEGRITY TEST")
print("=" * 60)

print(f"\nFlight records: {len(flights):,}")
print(f"Numeric origin records: {numeric_origin.sum():,}")
print(f"Numeric destination records: {numeric_destination.sum():,}")

print("\n===== NORMALIZED REFERENCES =====")
print(f"Invalid origin references: {invalid_origin.sum():,}")
print(f"Invalid destination references: {invalid_destination.sum():,}")

print("\n===== NORMALIZED AIRPORTS =====")
print(f"Unique origin airports: {origin.nunique():,}")
print(f"Unique destination airports: {destination.nunique():,}")

print("\n===== FINAL RESULT =====")

success = (
    len(flights) == 5_819_079
    and not invalid_origin.any()
    and not invalid_destination.any()
)

print("PASS" if success else "FAIL")

if not success:
    print("\nInvestigate invalid references before continuing.")

print("\nOriginal CSV files were not modified.")
