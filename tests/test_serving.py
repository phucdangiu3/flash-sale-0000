"""Offline tests for the Gold-to-PostgreSQL boundary. No database is required."""
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from scripts import load_serving as app


class ServingTests(unittest.TestCase):
    def setUp(self):
        self.folder = Path(self.enterContext(TemporaryDirectory()))
        self.header = ",".join(app.FIELDS) + "\n"
        self.line = "2027-01-01 00:00:00,SKU-01,9,8,1,1,1,0,0,118000,59000,59000,4165\n"

    def test_csv_parser_preserves_integers(self):
        data = (self.header + self.line * 384).encode("utf-8-sig")
        row = app.parse_csv(data)[0]
        self.assertIsInstance(row["sales_vnd"], int)
        self.assertEqual(row["remaining"], 4165)

    def test_shifted_columns(self):
        with self.assertRaisesRegex(ValueError, "columns"):
            app.parse_csv(self.header.replace("minute,sku", "sku,minute").encode())

    def test_partial_export(self):
        with self.assertRaisesRegex(ValueError, "384"):
            app.parse_csv((self.header + self.line * 383).encode())

    def test_extra_field(self):
        with self.assertRaisesRegex(ValueError, "field count"):
            app.parse_csv((self.header + self.line.replace("4165", "4165,0")).encode())

    def test_noninteger_money(self):
        with self.assertRaises(ValueError):
            app.parse_csv((self.header + self.line.replace("118000", "118000.5")).encode())

    def test_reuse_local_credentials(self):
        path = self.folder / "local"
        self.assertEqual(app.secret(path, "A="), app.secret(path, "A="))

    def test_unexpected_file_preserved(self):
        path = self.folder / "local"
        path.write_text("existing")
        with self.assertRaisesRegex(ValueError, "credential"):
            app.secret(path)
        self.assertEqual(path.read_text(), "existing")

    def test_hash_mismatch_blocks_loading(self):
        run = "a" * 32
        folder = self.folder / "gold" / run
        folder.mkdir(parents=True)
        for suffix in ("csv", "parquet"):
            (folder / ("sku_minute." + suffix)).write_bytes(b"changed")
        report = dict(replay_id=run, matched=True, timezone=app.ZONE, rows=384,
                      sha256={"csv": "a" * 64, "parquet": "b" * 64})
        with patch.object(app, "OUT", self.folder), patch.object(app, "read", return_value=report), \
             patch.object(app.run_spark, "reference", return_value=dict(replay_id=run)), \
             patch.object(app.run_spark, "verify"), self.assertRaisesRegex(ValueError, "Changed Gold csv"):
            app.snapshot()
