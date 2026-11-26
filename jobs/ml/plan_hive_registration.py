#!/usr/bin/env python3
"""Print idempotent partition SQL from a validated local batch manifest.

The caller must supply current Hive partition locations obtained by a
separately approved read-only metastore inspection. This utility never
connects to Hive or executes generated SQL.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from jobs.ml.hive_predictions import partition_registration_statements


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch-manifest", required=True)
    parser.add_argument("--existing-partitions", required=True)
    args = parser.parse_args()
    manifest = json.loads(Path(args.batch_manifest).read_text(encoding="utf-8"))
    existing_document = json.loads(Path(args.existing_partitions).read_text(encoding="utf-8"))
    if not isinstance(existing_document, list):
        raise ValueError("existing partitions file must be a list of {partition, location} objects")
    existing = {}
    for item in existing_document:
        if not isinstance(item, dict) or set(item) != {"partition", "location"}:
            raise ValueError("existing partitions entry must contain partition and location")
        key = item["partition"]
        if not isinstance(key, list) or len(key) != 4:
            raise ValueError("partition key must be [batch_id, model_version, flight_year, flight_month]")
        key = tuple(key)
        if key in existing:
            raise ValueError("existing partitions file contains duplicate partition keys")
        existing[key] = item["location"]
    plan = partition_registration_statements(
        manifest,
        existing_partition_locations=existing,
    )
    if not plan:
        print("No partition DDL required; all listed partitions already point to the expected location.")
    for item in plan:
        print(item["statement"])


if __name__ == "__main__":
    main()
