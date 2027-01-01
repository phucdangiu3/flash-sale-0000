"""Offline contract and fault-injection tests for the synthetic sale."""
import tempfile
import unittest
from collections import Counter
from pathlib import Path

from scripts.generate_events import deliveries, generate, reconcile


class SaleTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.rows = list(deliveries(10000, 42))
        cls.stats = reconcile(cls.rows, 10000, 42)

    def test_repeatability(self):
        self.assertEqual(self.rows, list(deliveries(10000, 42)))
        self.assertNotEqual(self.rows, list(deliveries(10000, 43)))

    def test_payment_retries(self):
        payments = [r for r in self.rows if r["event_type"] == "payment_succeeded"]
        by_order = {r["order_id"]: r["unit_price_vnd"] for r in payments}
        self.assertEqual(sum(by_order.values()), self.stats["deduplicated_vnd"])
        self.assertEqual(self.stats["retries"], len(payments) - len(by_order))
        self.assertEqual(self.stats["overcount_vnd"], 4565000)
        self.assertEqual(self.stats["deliveries"], 10025)

    def test_late_and_out_of_order(self):
        self.assertEqual(self.stats["delayed_over_30s"], 209)
        times = [row["event_time_ms"] for row in self.rows]
        self.assertNotEqual(times, sorted(times))

    def test_stockout_at_resolution(self):
        unique = {r["event_id"]: r for r in self.rows}
        stock = Counter()
        for r in sorted(unique.values(), key=lambda e: int(e["event_id"].rsplit("-", 1)[1])):
            sku = r["sku"]
            if r["event_type"] == "inventory_opened":
                stock[sku] += r["quantity"]
            if r["event_type"] == "payment_succeeded":
                self.assertGreater(stock[sku], 0)
                stock[sku] -= 1
            if r["event_type"] == "stockout":
                self.assertEqual(stock[sku], 0)
        self.assertEqual(self.stats["by_type"]["stockout"], 216)

    def test_conflicting_retry_fails(self):
        seen = set()
        for i, row in enumerate(self.rows):
            if row["event_id"] in seen:
                corrupt = self.rows.copy()
                corrupt[i] = dict(row, session_id=-1)
                with self.assertRaisesRegex(ValueError, "retry"):
                    reconcile(corrupt, 10000, 42)
                return
            seen.add(row["event_id"])
        self.fail("Expected at least one payment retry")

    def test_dropped_event_fails(self):
        with self.assertRaisesRegex(ValueError, "Missing events"):
            reconcile((r for r in self.rows if r["event_type"] != "stockout"), 10000, 42)

    def test_atomic_rerun(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "sale.jsonl"
            generate(path, 1000, 42)
            original = path.read_bytes()
            generate(path, 1000, 42)
            self.assertEqual(path.read_bytes(), original)
            with self.assertRaises(ValueError):
                generate(path, 999, 42)
            self.assertEqual(path.read_bytes(), original)


if __name__ == "__main__":
    unittest.main()
