import pandas as pd
from pathlib import Path

DATA = Path("data")

# Load reference data
master = pd.read_csv(
    DATA / "reference/bts_master_coordinate.csv",
    dtype=str
)

airports = pd.read_csv(
    DATA / "raw/airports.csv",
    dtype=str
)

# Read only airport columns from flights
flights = pd.read_csv(
    DATA / "raw/flights.csv",
    usecols=["ORIGIN_AIRPORT", "DESTINATION_AIRPORT"],
    dtype=str
)

# Count airport code usage
origin_counts = flights["ORIGIN_AIRPORT"].value_counts()
destination_counts = flights["DESTINATION_AIRPORT"].value_counts()

# Identify numeric IDs used in flights
used_ids = (
    set(flights["ORIGIN_AIRPORT"].dropna())
    | set(flights["DESTINATION_AIRPORT"].dropna())
)
used_ids = sorted(code for code in used_ids if code.isdigit())

airport_codes = set(airports["IATA_CODE"].dropna())

mapping_rows = []
unresolved = []

for airport_id in used_ids:
    records = master[master["AIRPORT_ID"] == airport_id]
    possible_codes = sorted(records["AIRPORT"].dropna().unique())

    # Keep codes actually used in the flight dataset
    used_codes = [
        code for code in possible_codes
        if origin_counts.get(code, 0) + destination_counts.get(code, 0) > 0
    ]

    if len(used_codes) != 1:
        unresolved.append((airport_id, possible_codes, used_codes))
        continue

    code = used_codes[0]

    mapping_rows.append({
        "AIRPORT_ID": airport_id,
        "IATA_CODE": code,
        "ORIGIN_FLIGHTS": int(origin_counts.get(code, 0)),
        "DESTINATION_FLIGHTS": int(destination_counts.get(code, 0)),
    })

mapping = pd.DataFrame(mapping_rows)

# Validation checks
duplicate_ids = mapping["AIRPORT_ID"].duplicated().sum()
duplicate_codes = mapping["IATA_CODE"].duplicated().sum()

unknown_codes = sorted(set(mapping["IATA_CODE"]) - airport_codes)

print("=" * 60)
print("FINAL AIRPORT MAPPING VALIDATION")
print("=" * 60)

print(f"Numeric IDs used in flights: {len(used_ids)}")
print(f"Successfully mapped IDs: {len(mapping)}")
print(f"Unresolved IDs: {len(unresolved)}")
print(f"Duplicate airport IDs: {duplicate_ids}")
print(f"Airport codes assigned to multiple IDs: {duplicate_codes}")
print(f"Codes missing from original airports.csv: {len(unknown_codes)}")

if unresolved:
    print("\nUnresolved identifiers:")
    for item in unresolved:
        print(item)

if unknown_codes:
    print("\nUnknown airport codes:")
    print(unknown_codes[:20])

# Save only when all checks pass
if (
    len(mapping) == len(used_ids)
    and not unresolved
    and duplicate_ids == 0
    and duplicate_codes == 0
    and not unknown_codes
):
    output = DATA / "reference/airport_id_mapping.csv"
    mapping.sort_values("AIRPORT_ID").to_csv(output, index=False)

    print(f"\nSUCCESS: Mapping saved to {output}")
else:
    print("\nVALIDATION FAILED: No mapping file was generated.")

print("\nOriginal CSV files were not modified.")
