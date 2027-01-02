"""Offline fault tests for the Prometheus exporter and dashboard contract."""
import json
from pathlib import Path
import unittest
from unittest.mock import patch

from monitoring import exporter as e


class MonitoringTests(unittest.TestCase):
    def setUp(self):
        self.row = dict.fromkeys(e.FIELDS, 0)
        self.row.update(replay_id="r", sales_vnd=80, raw_vnd=100, overcount_vnd=20,
                        deliveries=12, unique_events=10, retries=2, skus=24, minutes=16, gold_rows=384)
        self.report = dict(mode="integration", state="PASS", replay_id="r", overview=self.row.copy(),
                           started_utc="2027-01-01T10:00:00+00:00", seconds=9,
                           dag_run_id="test", checks=[{}] * 10)
        self.manifest = dict(replay_id="r")

    def test_matching_replay(self):
        self.assertTrue(e.audit_ok(self.report, self.manifest, self.row))

    def test_changed_replay(self):
        self.assertFalse(e.audit_ok(self.report, dict(replay_id="other"), self.row))

    def test_no_files_only_success(self):
        self.report["mode"] = "files"
        self.assertFalse(e.audit_ok(self.report, self.manifest, self.row))

    def test_wrong_revenue(self):
        self.row.update(sales_vnd=90)
        self.assertFalse(e.audit_ok(self.report, self.manifest, self.row))

    def test_stopped_scheduler_visible_after_pass(self):
        health = {k: {"status": "healthy"} for k in ("metadatabase", "triggerer", "dag_processor")}
        health["scheduler"] = {"status": "unhealthy"}
        with patch.object(e, "airflow", return_value=health), patch.object(e, "kafka", return_value=True), \
                patch.object(e, "postgres", return_value=self.row), \
                patch.object(e, "fetch", side_effect=[self.manifest, self.report]):
            metrics = e.collect().decode().splitlines()
        self.assertIn('flash_service_ok{service="scheduler"} 0', metrics)
        self.assertIn('flash_audit_ok 1', metrics)
        self.assertIn('flash_sales_vnd 80', metrics)

    def test_missing_services_emit_no_fabricated_sales(self):
        with patch.object(e, "airflow", return_value={}), patch.object(e, "kafka", return_value=False), \
                patch.object(e, "postgres", return_value={}), patch.object(e, "fetch", return_value={}):
            metrics = e.collect().decode()
        self.assertIn("flash_audit_ok 0", metrics)
        self.assertNotIn("flash_sales_vnd", metrics)

    def test_dashboard(self):
        root = Path(__file__).resolve().parents[1]
        board = json.loads((root / "monitoring/flash.json").read_text(encoding="utf-8"))
        self.assertEqual(board["uid"], "flash-ops")
        self.assertEqual(len({p["id"] for p in board["panels"]}), 17)
        self.assertTrue(all(p["datasource"]["uid"] == "flash-prom" for p in board["panels"]))
