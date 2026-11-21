
import pandas as pd
from pathlib import Path

DATA_DIR = Path("data/raw")

flights = pd.read_csv(DATA_DIR / "flights.csv", low_memory=False)
airports = pd.read_csv(DATA_DIR / "airports.csv")

known_codes = set(airports["IATA_CODE"].dropna().astype(str))

for column in ["ORIGIN_AIRPORT", "DESTINATION_AIRPORT"]:
    codes = flights[column].dropna().astype(str)
    unmatched = codes[~codes.isin(known_codes)]

    print("\n" + "=" * 55)
    print(f"{column} INVESTIGATION")
    print("=" * 55)

    print(f"Unmatched records: {len(unmatched):,}")
    print(f"Distinct unmatched codes: {unmatched.nunique():,}")

    print("\nMost frequent unmatched codes:")
    print(unmatched.value_counts().head(20).to_string())

    numeric_codes = unmatched.str.fullmatch(r"\d+")
    print(f"\nNumeric unmatched records: {numeric_codes.sum():,}")
    print(f"Non-numeric unmatched records: {(~numeric_codes).sum():,}")

    print("\nSample unmatched codes:")
    print(unmatched.drop_duplicates().head(20).tolist())

print("\nInvestigation completed.")
