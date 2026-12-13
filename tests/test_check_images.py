"""Tests for the fresh-machine image check."""

import unittest

from scripts.check_images import (
    BUILD_COMMANDS,
    CORE_IMAGES,
    LOCAL_IMAGES,
    missing_images,
)


class ImageCheckTests(unittest.TestCase):
    def test_all_present(self):
        self.assertEqual(missing_images(set(CORE_IMAGES + LOCAL_IMAGES)), [])

    def test_missing_local_images_are_reported_sorted(self):
        # The Spark image appears in both CORE_IMAGES and LOCAL_IMAGES; the
        # result must be de-duplicated.
        available = set(CORE_IMAGES) - {"flight-prediction-spark:4.2.1"}
        self.assertEqual(
            missing_images(available),
            sorted(LOCAL_IMAGES),
        )

    def test_build_commands_cover_every_built_image_in_order(self):
        self.assertEqual(
            list(BUILD_COMMANDS),
            [
                "docker compose build spark-master",
                "docker compose build superset",
                "docker compose build airflow",
            ],
        )
        self.assertIn("flight-prediction-spark:4.2.1", LOCAL_IMAGES)
        self.assertIn("flight-prediction-superset:6.1.0", LOCAL_IMAGES)
        self.assertIn("flight-prediction-airflow:2.11.2", LOCAL_IMAGES)


if __name__ == "__main__":
    unittest.main()
