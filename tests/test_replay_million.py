"""Small, offline checks for the replay's accounting and failure paths."""
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from replay_million import Audit, PREFIX, ROUTES


def row(seq=1, **updates):
    data = dict(event_id=f"{PREFIX}{seq}", schema_version=1, event_time_ms=1000,
                arrival_time_ms=1100, event_type="payment_succeeded", sku="SKU-01",
                order_id="order-1", quantity=1, unit_price_vnd=59000)
    data.update(updates)
    return data


class ReplayTests(unittest.TestCase):
    def setUp(self):
        self.audit = Audit()

    def put(self, event):
        self.audit.add(event, event["sku"].encode(), ROUTES[event["sku"]])

    def test_delayed_retry_does_not_sell_twice(self):
        self.put(row())
        self.put(row(arrival_time_ms=31001))
        self.assertEqual((self.audit.raw, self.audit.net), (118000, 59000))
        self.assertEqual((self.audit.retries, self.audit.delayed), (1, 1))
        self.assertEqual(self.audit.units["SKU-01"], 1)

    def test_transport_threshold_is_strict(self):
        self.put(row(arrival_time_ms=31000))
        self.assertEqual(self.audit.delayed, 0)

    def test_conflicting_price_fails(self):
        self.put(row())
        with self.assertRaisesRegex(ValueError, "Conflicting"):
            self.put(row(unit_price_vnd=99000))

    def test_key_and_partition(self):
        with self.assertRaisesRegex(ValueError, "key"):
            self.audit.add(row(), b"SKU-02", 0)
        with self.assertRaisesRegex(ValueError, "partition"):
            self.audit.add(row(), b"SKU-01", 2)

    def test_smoke_data_cannot_mix_with_full_run(self):
        with self.assertRaisesRegex(ValueError, "event ID"):
            self.put(row(event_id="fs1-10000-42-1"))

    def test_failed_payments_and_stockouts(self):
        self.put(row(1, event_type="payment_failed"))
        self.put(row(2, event_type="stockout"))
        self.assertEqual((self.audit.raw, self.audit.net, sum(self.audit.units.values())), (0, 0, 0))

    def test_no_partial_success(self):
        self.put(row())
        with self.assertRaisesRegex(ValueError, "Missing"):
            self.audit.finish()


if __name__ == "__main__":
    unittest.main()
