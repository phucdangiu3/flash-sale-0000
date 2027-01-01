"""Fault injection for step 11. No local files or services required."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from scripts import check_quality as q


def event(index=1, lag=1, kind="payment_succeeded"):
    return dict(event_id=str(index), sku="SKU-01", event_type=kind, quantity=1,
                unit_price_vnd=59000, event_time_ms=q.generator.START + 59999,
                arrival_time_ms=q.generator.START + 59999 + lag)


def manifest():
    return dict(replay_id="a" * 32, cluster=q.broker.CLUSTER, topic=q.broker.MAIN,
                source_sha256=q.replay.SOURCE_HASH,
                partitions=[dict(start=100, end=n + 100, count=n, sha256="b" * 64)
                            for n in (479287, 262593, 261070)])


class QualityTests(unittest.TestCase):
    def setUp(self):
        self.grid = q.Grid()
        self.grid.add(dict(event(0, 0, "inventory_opened"), quantity=2))
        self.run = "manual__flash_" + "b" * 32
        self.info = {"replay_id": "a" * 32}
        self.record = dict(dag_id=q.airflow.DAG, dag_run_id=self.run, overview=self.info,
                           state="success", tasks=dict.fromkeys(q.airflow.TASKS, "success"),
                           replay_id=self.info["replay_id"], metadata_backend="postgresql")

    def test_retry_stays_in_event_minute(self):
        self.grid.add(event(lag=30_000))
        self.grid.add(event(lag=30_001))
        rows = list(self.grid.rows())
        self.assertEqual(len(rows), 384)
        first = rows[0]
        self.assertEqual((first["delayed"], first["payments"], first["retries"]), (1, 1, 1))
        self.assertEqual((first["raw_vnd"], first["sales_vnd"]), (118000, 59000))
        self.assertEqual((rows[24]["deliveries"], rows[24]["remaining"]), (0, 1))

    def test_zero_inventory_and_rollup(self):
        self.grid.add(event())
        self.grid.add(event(2))
        self.grid.add(event(3, kind="stockout"))
        self.grid.add(event(4, kind="payment_failed"))
        rows = list(self.grid.rows())
        minutes, products = q.rollups(rows, "r")
        self.assertEqual(products[0]["first_empty_minute"], q.MINUTES[0])
        self.assertEqual(products[0]["stockouts"], 1)
        self.assertEqual(minutes[-1]["cumulative_vnd"], 118000)
        self.assertEqual(minutes[0]["failed"], 1)

    def test_oversold(self):
        for n in range(3):
            self.grid.add(event(n + 1))
        with self.assertRaisesRegex(ValueError, "Negative inventory"):
            list(self.grid.rows())

    def test_outside_sale(self):
        with self.assertRaisesRegex(ValueError, "outside"):
            self.grid.add(dict(event(), event_time_ms=q.generator.START - 1))

    def test_swapped_values_same_grand_total(self):
        with self.assertRaisesRegex(ValueError, "sales_vnd"):
            q.compare_rows([dict(sales_vnd=5), dict(sales_vnd=7)],
                           [dict(sales_vnd=7), dict(sales_vnd=5)], "Gold")

    def test_nonzero_start_supported(self):
        m = manifest()
        self.assertEqual(q.validate_manifest(m), m["replay_id"])

    def test_short_partition(self):
        m = manifest()
        m["partitions"][2]["end"] -= 1
        with self.assertRaisesRegex(ValueError, "partition 2"):
            q.validate_manifest(m)

    def test_wrong_topic(self):
        with self.assertRaisesRegex(ValueError, "source"):
            q.validate_manifest(dict(manifest(), topic=q.broker.SMOKE))

    def test_old_dag_rejected(self):
        with self.assertRaisesRegex(ValueError, "different run"):
            q.check_run(self.record, "manual__flash_" + "c" * 32, self.info)

    def test_other_replay_rejected(self):
        with self.assertRaisesRegex(ValueError, "different run"):
            q.check_run(dict(self.record, replay_id="c" * 32), self.run, self.info)

    def test_skipped_task_rejected(self):
        self.record["tasks"]["build_gold"] = "skipped"
        with self.assertRaisesRegex(ValueError, "Incomplete"):
            q.check_run(self.record, self.run, self.info)

    def test_last_failed_run_cannot_use_old_success(self):
        with patch.object(q, "read", return_value={"flash": "local"}), \
                patch.object(q.airflow, "login", return_value="test"), \
                patch.object(q.airflow, "healthy", return_value=True), \
                patch.object(q.airflow, "request", return_value={"dag_runs": [{"state": "failed"}]}):
            with self.assertRaisesRegex(ValueError, "not succeeded"):
                q.latest_run()

    def test_checkpoint_drift(self):
        with patch.object(q.subprocess, "run") as proc:
            proc.return_value.returncode = 0
            proc.return_value.stdout = '{"bronze":{"batch":2}}'
            with self.assertRaisesRegex(ValueError, "checkpoints differ"):
                q.check_state(manifest(), {"checkpoints": {"bronze": {"batch": 1}}})

    def test_failure_replaces_stale_green_report(self):
        with TemporaryDirectory() as tmp, patch.object(q, "OUT", Path(tmp)), \
                patch.object(q, "ROOT", Path(tmp)), patch("builtins.print"):
            path = Path(tmp) / "quality/integration.json"
            path.parent.mkdir()
            path.write_text('{"state":"PASS"}')
            self.assertEqual(q.execute(False), 1)
            info = json.loads(path.read_text())
            self.assertEqual((info["state"], info["stage"]), ("FAIL", "Kafka manifest"))
            self.assertFalse((path.parent / "files.json").exists())
