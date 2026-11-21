import pandas as pd
import re
from pathlib import Path

DATA = Path("data")

def normalize(value):
    value = str(value).lower().strip()
    return re.sub(r"[^a-z0-9]", "", value)

print("=" * 60)
print("AIRPORT ID -> IATA MAPPING AUDIT")
print("=" * 60)

# 1. Load existing airport reference
airports = pd.read_csv(
    DATA / "raw/airports.csv",
    dtype=str,
    encoding="utf-8"
)

# 2. Load BTS lookup using Windows-1252 encoding
lookup = pd.read_csv(
    DATA / "reference/bts_airport_lookup_download",
    dtype=str,
    encoding="cp1252"
)

# 3. Load only the airport columns from flights
flights = pd.read_csv(
    DATA / "raw/flights.csv",
    usecols=["ORIGIN_AIRPORT", "DESTINATION_AIRPORT"],
    dtype=str
)

# 4. Identify numeric IDs used by flights
origin_ids = set(flights["ORIGIN_AIRPORT"].dropna())
destination_ids = set(flights["DESTINATION_AIRPORT"].dropna())

used_ids = {
    code for code in origin_ids | destination_ids
    if code.isdigit()
}

# 5. Build city/state index from airports.csv
airport_index = {}

for _, row in airports.iterrows():
    key = (
        normalize(row["CITY"]),
        normalize(row["STATE"])
    )

    airport_index.setdefault(key, []).append(row["IATA_CODE"])

# 6. Parse BTS descriptions and match by city/state
mapping = {}
ambiguous = {}

for _, row in lookup.iterrows():
    code = row["Code"].strip()
    description = row["Description"].strip()

    if ": " not in description:
        continue

    location = description.split(": ", 1)[0]

    if "," not in location:
        continue

    city, state = location.rsplit(",", 1)

    key = (normalize(city), normalize(state))
    candidates = sorted(set(airport_index.get(key, [])))

    if len(candidates) == 1:
        mapping[code] = candidates[0]
    elif len(candidates) > 1:
        ambiguous[code] = candidates

# 7. Calculate coverage
matched = used_ids & mapping.keys()
unmatched = used_ids - mapping.keys()

coverage = (
    len(matched) / len(used_ids) * 100
    if used_ids else 0
)

print(f"\nAirports reference rows: {len(airports):,}")
print(f"BTS lookup rows: {len(lookup):,}")
print(f"Distinct numeric IDs in flights: {len(used_ids):,}")
print(f"Successfully mapped IDs: {len(matched):,}")
print(f"Unmapped IDs: {len(unmatched):,}")
print(f"Ambiguous BTS mappings: {len(ambiguous):,}")
print(f"Mapping coverage: {coverage:.2f}%")

print("\nKnown identifier examples:")

for code in ["10397", "10721", "11292", "11298", "13930"]:
    print(f"{code} -> {mapping.get(code, 'NOT MATCHED')}")

print("\nFirst 20 unmapped IDs:")

for code in sorted(unmatched)[:20]:
    result = lookup.loc[
        lookup["Code"] == code, "Description"
    ]

    description = result.iloc[0] if not result.empty else "Not found"
    print(f"{code} -> {description}")

print("\nFirst 10 ambiguous mappings:")

for code, candidates in list(ambiguous.items())[:10]:
    print(f"{code} -> {candidates}")

print("\nAudit completed. Original CSV files were not modified.")
