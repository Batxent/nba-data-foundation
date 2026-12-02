import json

import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from nba_foundation import Catalog, build, restore, verify
from nba_foundation.changes import changes
from nba_foundation.demo import demo
from nba_foundation.release import checksum
from nba_foundation.storage import compact


class CompactTests(unittest.TestCase):
    def setUp(self):
        holder = tempfile.TemporaryDirectory()
        self.addCleanup(holder.cleanup)
        self.root = Path(holder.name)
        self.out = self.root / "warehouse"
        self.inputs = self.root / "inputs"
        demo(self.inputs)
        self.first = build(self.inputs, self.out)
        self.source = self.inputs / "injury_reports.ndjson"
        self.original = self.source.read_bytes()
        row = json.loads(self.original)
        row["received_at"] = "2020-01-02T16:50:00Z"
        self.source.write_text(json.dumps(row) + "\n")
        self.second = build(self.inputs, self.out)

    def test_move_read_restore_diff_and_reactivate(self):
        first = self.out / "releases" / self.first
        digest = checksum(first / "catalog.duckdb")
        with Catalog(self.out, self.first) as reader:
            self.assertEqual(compact(self.out, 2)["compacted"], [])
            result = compact(self.out)
            self.assertEqual(result["compacted"], [self.first])
            self.assertTrue(reader.datasets())
            with reader.connection() as db:
                self.assertEqual(db.sql("select count(*) from games").fetchone()[0], 2)
        self.assertFalse((first / "catalog.duckdb").exists())
        self.assertEqual(compact(self.out)["compacted"], [])
        moved = self.root / "moved"
        self.out.rename(moved)
        verify(moved, self.first)
        with Catalog(moved, self.first) as cat:
            self.assertEqual(len(cat.scan("events").preview()), 4)
        self.assertEqual(
            changes(moved, self.first, self.second)["partitions"][0]["table"],
            "injury_reports",
        )
        target = restore(moved, self.first, self.root / "restored.duckdb")
        self.assertEqual(checksum(target), digest)
        self.source.write_bytes(self.original)
        self.assertEqual(build(self.inputs, moved), self.first)
        self.assertTrue((moved / "releases" / self.first / "catalog.duckdb").exists())

    def test_failed_validation_preserves_original(self):
        with patch("nba_foundation.storage.unpack", side_effect=ValueError("injected")):
            with self.assertRaises(ValueError):
                compact(self.out)
        verify(self.out, self.first)
        compact(self.out)
        block = next((self.out / "catalog-blocks").iterdir())
        block.unlink()
        with self.assertRaises(FileNotFoundError):
            verify(self.out, self.first)
        verify(self.out, self.second)
