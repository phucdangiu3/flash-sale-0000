"""Offline tests for interrupted consumption, recovery evidence and measurement."""
import hashlib
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import MagicMock, patch

from scripts import recovery_benchmark as drill


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        self.m = dict(replay_id="a"*32, topic="test", cluster="local", partitions=[
            dict(start=10, end=200010, count=200000, sha256=hashlib.sha256(b"OK").hexdigest())
            for _ in range(3)])
        self.state = dict(replay_id=self.m["replay_id"], counts=[40000, 30000, 30000],
                          offsets=[40010, 30010, 30010])
        self.witness = [[0, 40010+i] for i in range(1000)]

    def checkpoint(self):
        return drill.verify_checkpoint(self.m, self.state, self.witness)

    def test_valid_nonzero_offsets(self):
        self.assertEqual(len(self.checkpoint()), 1000)

    def test_wrong_replay(self):
        self.state["replay_id"] = "b"*32
        with self.assertRaisesRegex(ValueError, "Wrong checkpoint"):
            self.checkpoint()

    def test_missing_partition(self):
        self.state["offsets"].pop()
        with self.assertRaisesRegex(ValueError, "Missing checkpoint"):
            self.checkpoint()

    def test_offset_behind_saved_prefix(self):
        self.state["offsets"][1] -= 1
        with self.assertRaisesRegex(ValueError, "bounds"):
            self.checkpoint()

    def test_duplicate_in_flight(self):
        self.witness[1] = self.witness[0]
        with self.assertRaisesRegex(ValueError, "witness"):
            self.checkpoint()

    def test_offset_skips_pending_delivery(self):
        self.state["offsets"][0] += 1
        with self.assertRaisesRegex(ValueError, "outside"):
            self.checkpoint()

    def test_unrecovered_pending(self):
        with self.assertRaisesRegex(ValueError, "Unrecovered"):
            drill.verify_recovery(self.m, [], [], {(2, 45000)})

    def test_same_count_different_bytes(self):
        hashes = [hashlib.sha256(x) for x in (b"OK", b"NO", b"OK")]
        with self.assertRaisesRegex(ValueError, "partition 1"):
            drill.verify_recovery(self.m, [200000]*3, hashes, set())

    def test_worker_only_persists_prefix(self):
        records = ((p, off, b"A", b'{"sku":"A"}') for p, off in
                   [(0, 10), (2, 10), (0, 11), (1, 10), (0, 12)])
        with TemporaryDirectory() as tmp, patch.object(drill, "deliveries", return_value=records), \
                patch.object(drill, "SAVED", 3), patch.object(drill, "IN_FLIGHT", 2):
            path = Path(tmp)
            with self.assertRaises(SystemExit) as exc:
                drill.interrupt(self.m, path)
            self.assertEqual(exc.exception.code, drill.EXPECTED_EXIT)
            cp = drill.read(path / "checkpoint.json")
            witness = drill.read(path / "witness.json")
            self.assertEqual(cp["offsets"], [12, 10, 11])
            self.assertEqual(drill.verify_checkpoint(self.m, cp, witness), {(1, 10), (0, 12)})
            self.assertEqual((path / "part-1").read_bytes(), b"")

    def test_retention_failure_closes_without_assignment(self):
        client = MagicMock()
        client.list_topics.return_value.cluster_id = "local"
        client.list_topics.return_value.topics = {"test": None}
        client.get_watermark_offsets.return_value = (50000, 600000)
        with patch.object(drill.kafka, "Consumer", return_value=client) as factory:
            with self.assertRaisesRegex(ValueError, "Unavailable"):
                next(drill.deliveries(self.m, self.state["offsets"]))
            config = factory.call_args.args[0]
            for key in ("enable.auto.commit", "enable.auto.offset.store", "allow.auto.create.topics"):
                self.assertIs(config[key], False)
            client.assign.assert_not_called()
            client.close.assert_called_once()

    def test_amount_copy_and_recheck(self):
        rows = [dict(sales_vnd=100)]
        with patch.object(drill.serving, "validate", side_effect=[ValueError("Revenue mismatch"), {}]) as v:
            self.assertEqual(drill.reject_bad_gold(rows, {}, []), {})
            self.assertEqual(v.call_args_list[0].args[0][0]["sales_vnd"], 101)
            self.assertEqual(rows[0]["sales_vnd"], 100)

    def test_wrong_rejection_is_not_a_pass(self):
        with patch.object(drill.serving, "validate", side_effect=ValueError("Wrong grid")):
            with self.assertRaisesRegex(ValueError, "Wrong grid"):
                drill.reject_bad_gold([{"sales_vnd": 1}], {}, [])

    def test_timeout_must_happen(self):
        with patch.object(drill, "reader", return_value=MagicMock()):
            with self.assertRaisesRegex(ValueError, "Expected a statement timeout"):
                drill.recover_query({}, {})


class MeasurementTests(unittest.TestCase):
    def test_nearest_rank_and_median(self):
        stats = drill.latency(list(range(40, 0, -1)))
        self.assertEqual((stats["median_ms"], stats["p95_ms"]), (20.5, 38))

    @patch("builtins.print")
    def test_skip_warmup_and_count_deliveries(self, _print):
        with patch.object(drill.quality, "check_kafka") as scan, \
                patch.object(drill, "perf_counter", side_effect=[0, 100, 100, 102, 102, 105, 105, 106]):
            out = drill.kafka_benchmark({"partitions": [{"count": 30}, {"count": 60}]}, 3)
            self.assertEqual(scan.call_count, 4)
            self.assertEqual(len(out["runs"]), 3)
            self.assertEqual(out["median_deliveries_per_s"], 45)

    def test_unstable_query_aborts(self):
        db = MagicMock()
        db.__enter__.return_value = db
        db.execute.return_value.fetchall.side_effect = [[dict(replay_id="a", amount=i)] for i in (1, 2)]
        with patch.object(drill, "reader", return_value=db), \
                patch.object(drill, "VIEWS", {"test": (1, "SELECT 1")}):
            with self.assertRaisesRegex(ValueError, "Result changed"):
                drill.sql_benchmark("a", 20)
