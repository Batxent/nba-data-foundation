import json
import shutil
import tempfile
import unittest
from pathlib import Path

import duckdb

from nba_foundation import build, restore, verify
from nba_foundation.demo import demo
from nba_foundation.changes import changes


class ReleaseTests(unittest.TestCase):
    def setUp(self):
        holder = tempfile.TemporaryDirectory()
        self.addCleanup(holder.cleanup)
        self.root = Path(holder.name)
        self.input = self.root / "input"
        demo(self.input)
        self.out = self.root / "warehouse"

    def test_build_replay_and_relocate(self):
        first = build(self.input, self.out)
        self.assertEqual(build(self.input, self.out), first)
        shutil.rmtree(self.input)
        moved = self.root / "moved"
        self.out.rename(moved)
        verify(moved, first)
        db = self.root / "copy.duckdb"
        restore(moved, first, db)
        with duckdb.connect(str(db), read_only=True) as con:
            self.assertEqual(con.sql("select count(*) from games").fetchone()[0], 2)
            self.assertEqual(con.sql("select count(*) from events").fetchone()[0], 4)
            self.assertEqual(
                con.sql(
                    "select count(*) from coverage where status='missing'"
                ).fetchone()[0],
                1,
            )
            self.assertEqual(
                con.sql("select count(*) from injury_t60_system").fetchone()[0], 0
            )
            self.assertEqual(
                con.sql("select count(*) from injury_t60_published").fetchone()[0], 1
            )

    def test_invalid_rebuild_preserves_current(self):
        first = build(self.input, self.out)
        p = self.input / "games.ndjson"
        p.write_bytes(p.read_bytes() + p.read_bytes())
        with self.assertRaises((ValueError, duckdb.Error)):
            build(self.input, self.out)
        self.assertEqual((self.out / "CURRENT").read_text().strip(), first)
        verify(self.out, first)

    def test_claimed_coverage_requires_observed_rows_and_final_score(self):
        path = self.input / "events.ndjson"
        rows = [json.loads(line) for line in path.read_text().splitlines()]
        rows[-1]["score_home"] = 99
        path.write_text("".join(json.dumps(row) + "\n" for row in rows))
        with self.assertRaises(ValueError):
            build(self.input, self.out)
        self.assertFalse((self.out / "CURRENT").exists())

    def test_historical_release_survives_new_version(self):
        first = build(self.input, self.out)
        path = self.input / "injury_reports.ndjson"
        row = json.loads(path.read_text())
        row["received_at"] = "2020-01-02T16:50:00Z"
        path.write_text(json.dumps(row) + "\n")
        second = build(self.input, self.out)
        self.assertNotEqual(first, second)
        diff = changes(self.out, first, second)
        self.assertEqual([p["table"] for p in diff["partitions"]], ["injury_reports"])
        self.assertEqual(diff["coverage"], [])
        for version, count in ((first, 0), (second, 1)):
            database = self.root / (version + ".duckdb")
            restore(self.out, version, database)
            with duckdb.connect(str(database), read_only=True) as db:
                self.assertEqual(
                    db.sql("select count(*) from injury_t60_system").fetchone()[0],
                    count,
                )

    def test_corrupted_partition_is_rejected(self):
        first = build(self.input, self.out)
        manifest = json.loads(
            (self.out / "releases" / first / "manifest.json").read_bytes()
        )
        key = manifest["tables"]["events"][0]["sha256"]
        (self.out / "objects" / (key + ".parquet")).write_bytes(b"bad")
        with self.assertRaises(ValueError):
            verify(self.out, first)
