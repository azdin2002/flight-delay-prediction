#!/usr/bin/env python3
"""Report Docker images required by compose.yaml that are missing locally."""

from __future__ import annotations

import argparse
import subprocess

CORE_IMAGES = (
    "postgres:16-alpine",
    "apache/hadoop:3.5.0",
    "apache/hive:standalone-metastore-4.1.0",
    "flight-prediction-spark:4.2.1",
)
LOCAL_IMAGES = (
    "flight-prediction-spark:4.2.1",
    "flight-prediction-superset:6.1.0",
    "flight-prediction-airflow:2.11.2",
)
BUILD_COMMANDS = (
    "docker compose build spark-master",
    "docker compose build superset",
    "docker compose build airflow",
)


def missing_images(available: set[str], required: tuple[str, ...] = CORE_IMAGES + LOCAL_IMAGES) -> list[str]:
    """Return required image tags that are not in ``available``."""
    return sorted({image for image in required if image not in available})


def local_images() -> set[str]:
    result = subprocess.run(
        ["docker", "images", "--format", "{{.Repository}}:{{.Tag}}"],
        check=True,
        capture_output=True,
        text=True,
    )
    return set(result.stdout.splitlines())


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.parse_args()
    missing = missing_images(local_images())
    if not missing:
        print("All required images are present locally.")
        return 0
    print("Missing images:")
    for image in missing:
        print(f"  {image}")
    print("Build the local images before any --no-build --pull never command:")
    for command in BUILD_COMMANDS:
        print(f"  {command}")
    print("Pulled images are fetched by the first `docker compose up -d`.")
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
