"""Tests for the deterministic demo extract helper."""

import hashlib
import tempfile
import unittest
from pathlib import Path

from scripts.demo_extract import DEMO_AIRLINES, DEMO_MONTH, write_extract

HEADER = "YEAR,MONTH,DAY,DAY_OF_WEEK,AIRLINE,ORIGIN\n"
KEEP = "2015,11,1,1,AA,SEA\n"


class DemoExtractTests(unittest.TestCase):
    def test_extract_keeps_header_selected_airlines_and_month(self):
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp) / "flights.csv"
            source.write_text(
                HEADER
                + KEEP
                + "2015,11,1,1,DL,SEA\n"
                + "2015,11,1,1,WN,SEA\n"
                + "2015,11,1,1,UA,SEA\n"
                + "2015,12,1,1,AA,SEA\n",
                encoding="utf-8",
            )
            destination = Path(tmp) / "extract" / "flights.csv"
            report = write_extract(source, destination)
            self.assertEqual(report["lines"], 4)
            self.assertEqual(report["rows"], 3)
            self.assertEqual(report["sha256"], hashlib.sha256(destination.read_bytes()).hexdigest())
            rows = destination.read_text(encoding="utf-8").splitlines()
            self.assertEqual(rows[0], HEADER.strip())
            self.assertEqual(len(rows), 4)
            self.assertNotIn("UA", "\n".join(rows))
            self.assertNotIn("2015,12", "\n".join(rows))

    def test_selection_constants_are_exactly_month_11_and_aa_dl_wn(self):
        self.assertEqual(DEMO_MONTH, "11")
        self.assertEqual(set(DEMO_AIRLINES), {"AA", "DL", "WN"})


if __name__ == "__main__":
    unittest.main()
