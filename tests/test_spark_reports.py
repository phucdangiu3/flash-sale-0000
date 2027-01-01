"""Check the host-side reconciliation without requiring Java, Docker or Spark."""
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from scripts import run_spark


class SparkReportTests(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.folder = Path(scratch.name)
        inventory = {f"SKU-{i:02d}": {"sales_vnd": 100, "sold": 1, "remaining": 9}
                     for i in range(1, 25)}
        self.ref = dict(replay_id="a" * 32, by_sku=inventory,
                        by_type={"payment_succeeded": 24, "stockout": 1},
                        unique_events=49, deduplicated_vnd=2400)
        self.save_summary()
        self.minute = self.folder / "minute_sales.csv"
        self.minute.write_text("minute,unique_events,sales_vnd,payments,stockouts\n"
                               "00:00,29,1200,12,1\n00:01,20,1200,12,0\n")
        self.stock = self.folder / "inventory.csv"
        self.stock.write_text("sku,sales_vnd,sold,remaining\n" +
                              "".join(f"{sku},100,1,9\n" for sku in inventory))

    def save_summary(self, **changes):
        report = dict(self.ref, matched=True, minute_windows=2)
        report.update(changes)
        (self.folder / "summary.json").write_text(json.dumps(report))

    def test_three_exports(self):
        self.enterContext(patch("builtins.print"))
        self.assertEqual(len(run_spark.verify(self.folder, self.ref)), 3)

    def test_wrong_replay(self):
        self.save_summary(replay_id="b" * 32)
        with self.assertRaisesRegex(ValueError, "replay_id"):
            run_spark.verify(self.folder, self.ref)

    def test_wrong_total(self):
        self.minute.write_text(self.minute.read_text().replace("1200", "1201", 1))
        with self.assertRaisesRegex(ValueError, "sales_vnd"):
            run_spark.verify(self.folder, self.ref)

    def test_repeated_minute(self):
        self.minute.write_text(self.minute.read_text().replace("00:01", "00:00"))
        with self.assertRaisesRegex(ValueError, "time windows"):
            run_spark.verify(self.folder, self.ref)

    def test_wrong_quantity(self):
        self.stock.write_text(self.stock.read_text().replace(",1,9", ",2,8", 1))
        with self.assertRaisesRegex(ValueError, "Inventory"):
            run_spark.verify(self.folder, self.ref)

    def test_different_manifest(self):
        with patch.object(run_spark, "read_json", side_effect=[{"replay_id": "c" * 32}, self.ref]):
            with self.assertRaisesRegex(ValueError, "Different replay"):
                run_spark.reference()


if __name__ == "__main__":
    unittest.main()
