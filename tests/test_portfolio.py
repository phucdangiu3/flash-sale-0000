"""The published benchmark is a regression fixture, independent of local services."""
from pathlib import Path
import unittest

from scripts import check_portfolio as portfolio


class PortfolioTests(unittest.TestCase):
    def setUp(self):
        self.report = portfolio.read(Path(__file__).resolve().parents[1] / "docs/windows-benchmark.json")

    def test_reference(self):
        portfolio.validate(self.report)

    def test_skipped_delivery(self):
        self.report["consumer"]["read_after_restart"] -= 1
        with self.assertRaisesRegex(ValueError, "Incomplete recovery"):
            portfolio.validate(self.report)

    def test_raw_amount(self):
        self.report["consumer"]["raw_vnd"] += 1
        with self.assertRaisesRegex(ValueError, "Revenue mismatch"):
            portfolio.validate(self.report)

    def test_wrong_throughput(self):
        self.report["kafka"]["runs"][1]["seconds"] += 1
        with self.assertRaisesRegex(ValueError, "scan rate"):
            portfolio.validate(self.report)

    def test_median_excludes_warmup(self):
        self.report["kafka"]["median_deliveries_per_s"] += 10
        with self.assertRaisesRegex(ValueError, "summary"):
            portfolio.validate(self.report)

    def test_wrong_p95(self):
        self.report["views"]["v_overview"]["p95_ms"] = 5.0598
        with self.assertRaisesRegex(ValueError, "Latency mismatch"):
            portfolio.validate(self.report)

    def test_tracked_files(self):
        portfolio.check_paths([".env.example", "docs/windows-benchmark.json", "tests/test_quality.py"])
        for path in [".env.serving-admin", ".venv/bin/python", "outputs/kafka/manifest.json",
                     "data/sale.jsonl", "scripts/__pycache__/check.pyc"]:
            with self.subTest(path=path), self.assertRaises(ValueError):
                portfolio.check_paths([path])
