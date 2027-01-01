"""Host-side tests. Run from the repository root without PySpark."""
import json
from pathlib import Path
import tempfile
import unittest

from spark.build_gold import MINUTES, checkpoints, validate


class GoldTests(unittest.TestCase):
    def setUp(self):
        inventory = {f"SKU-{i:02d}": dict(sold=1, remaining=9, sales_vnd=100)
                     for i in range(1, 25)}
        self.ref = dict(by_sku=inventory, deliveries=72, unique_events=48, delayed_over_30s=0,
                        payment_retries=24, by_type=dict(payment_succeeded=24, payment_failed=0, stockout=0),
                        raw_vnd=4800, deduplicated_vnd=2400, overcount_vnd=2400)
        self.rows, self.minutes = [], []
        for i, m in enumerate(MINUTES):
            paid = int(i == 1)
            events = paid + int(i == 0)
            self.minutes.append(dict(minute=m, unique_events=24*events, payments=24*paid,
                                     sales_vnd=2400*paid, stockouts=0))
            for sku in inventory:
                self.rows.append(dict(minute=m, sku=sku, deliveries=events+paid, unique_events=events,
                                      delayed=0, retries=paid, payments=paid, failed=0, stockouts=0,
                                      raw_vnd=paid*200, sales_vnd=paid*100, overcount_vnd=paid*100,
                                      remaining=10-int(i >= 1)))

    def verify(self):
        return validate(self.rows, self.ref, self.minutes)

    def test_empty_minutes_carry_stock(self):
        self.assertEqual(self.verify()["sales_vnd"], 2400)

    def test_duplicate_key(self):
        self.rows[2] = self.rows[1]
        with self.assertRaisesRegex(ValueError, "grid"):
            self.verify()

    def test_bad_intermediate_balance(self):
        self.rows[145]["remaining"] = 10
        with self.assertRaisesRegex(ValueError, "running stock"):
            self.verify()

    def test_lost_retry(self):
        self.rows[24]["retries"] = 0
        with self.assertRaisesRegex(ValueError, "delivery counts"):
            self.verify()

    def test_shifted_minute(self):
        self.minutes[0]["sales_vnd"] += 100
        self.minutes[1]["sales_vnd"] -= 100
        with self.assertRaisesRegex(ValueError, "Minute mismatch"):
            self.verify()

    def test_wrong_revenue(self):
        self.rows[24]["raw_vnd"] += 1
        with self.assertRaisesRegex(ValueError, "Revenue mismatch"):
            self.verify()


class CheckpointTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        for name in ("bronze", "silver"):
            cp = self.root / "checkpoints" / name
            for folder in (cp / "offsets", cp / "commits", self.root / name / "_spark_metadata"):
                folder.mkdir(parents=True)
                (folder / "0").write_text("v1\n{}")
            (cp / "metadata").write_text(json.dumps(dict(id=name)))
            source = {"topic": {"0": 9}} if name == "bronze" else {"logOffset": 0}
            (cp / "offsets/0").write_text("v1\n{}\n" + json.dumps(source))
        (cp / "state/0").mkdir(parents=True)
        (cp / "sources/0").mkdir(parents=True)
        (cp / "sources/0/0").touch()

    def test_later_kafka_end_is_valid(self):
        self.assertEqual(checkpoints(self.root, "topic", [{"end": 8}])["silver"]["batch"], 0)

    def test_lagging_partition(self):
        with self.assertRaisesRegex(ValueError, "Behind Kafka"):
            checkpoints(self.root, "topic", [{"end": 10}])

    def test_interrupted_batch(self):
        (self.root / "checkpoints/silver/offsets/1").touch()
        with self.assertRaisesRegex(ValueError, "unfinished batch"):
            checkpoints(self.root, "topic", [{"end": 9}])
