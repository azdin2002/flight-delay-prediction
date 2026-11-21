#!/usr/bin/env python3

import subprocess
import sys
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
SPARK_SUBMIT = "/opt/spark/bin/spark-submit"

STEPS = [
    # 1. Database
    "create_hive_database.py",

    # 2. Raw external tables
    "create_raw_airlines.py",
    "create_raw_airports.py",
    "create_raw_airport_mapping.py",
    "create_raw_bts_coordinates.py",
    "create_raw_flights.py",

    # 3. Clean views
    "create_airlines_view.py",
    "create_airports_view.py",
    "create_airport_mapping_view.py",
    "create_bts_airport_reference_view.py",
    "create_flights_view.py",

    # 4. Validation
    "validate_flights_view.py",
]


def main():
    print("=" * 65, flush=True)
    print("FLIGHT DELAY PREDICTION - HIVE SETUP", flush=True)
    print("=" * 65, flush=True)

    if not Path(SPARK_SUBMIT).is_file():
        print(f"ERROR: spark-submit not found: {SPARK_SUBMIT}")
        return 1

    for index, filename in enumerate(STEPS, start=1):
        script_path = SCRIPT_DIR / filename

        if not script_path.is_file():
            print(f"ERROR: Missing script: {script_path}")
            return 1

        print(f"\n[{index}/{len(STEPS)}] Running {filename}", flush=True)
        print("-" * 65, flush=True)

        command = [
            SPARK_SUBMIT,
            "--master", "local[*]",
            str(script_path),
        ]

        try:
            subprocess.run(command, check=True)
        except subprocess.CalledProcessError as error:
            print(
                f"\nFAILED: {filename} (exit code {error.returncode})",
                flush=True,
            )
            print("Hive setup stopped. Fix the error before retrying.")
            return error.returncode or 1

        print(f"SUCCESS: {filename}", flush=True)

    print("\n" + "=" * 65, flush=True)
    print("HIVE SETUP COMPLETED SUCCESSFULLY", flush=True)
    print("=" * 65, flush=True)

    return 0


if __name__ == "__main__":
    sys.exit(main())
