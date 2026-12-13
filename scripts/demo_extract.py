#!/usr/bin/env python3
"""Build a deterministic demo extract and report its line count and SHA256."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

DEMO_MONTH = "11"
DEMO_AIRLINES = frozenset({"AA", "DL", "WN"})


def write_extract(source: Path, destination: Path) -> dict[str, object]:
    destination.parent.mkdir(parents=True, exist_ok=True)
    lines = 0
    with source.open("r", newline="", encoding="utf-8") as reader, destination.open(
        "w", newline="", encoding="utf-8"
    ) as writer:
        for index, line in enumerate(reader):
            if index == 0:
                writer.write(line)
                lines += 1
                continue
            fields = line.split(",")
            if len(fields) > 4 and fields[1] == DEMO_MONTH and fields[4] in DEMO_AIRLINES:
                writer.write(line)
                lines += 1
    digest = hashlib.sha256(destination.read_bytes()).hexdigest()
    return {"lines": lines, "rows": lines - 1, "sha256": digest, "path": str(destination)}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("destination", type=Path)
    args = parser.parse_args()
    if not args.source.is_file():
        parser.error(f"source CSV not found: {args.source}")
    print(json.dumps(write_extract(args.source, args.destination), sort_keys=True))


if __name__ == "__main__":
    main()
