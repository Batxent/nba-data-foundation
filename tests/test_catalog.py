import tempfile
import unittest
from datetime import date
from pathlib import Path

from nba_foundation import Catalog, GameScope, build
from nba_foundation.demo import demo


class CatalogTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        inputs = self.root / "inputs"
        demo(inputs)
        self.warehouse = self.root / "wh"
        self.version = build(inputs, self.warehouse)

    def test_pinned_discovery_query_and_partition_plan(self):
        with Catalog(self.warehouse) as cat:
            self.assertEqual(cat.release_id, self.version)
            self.assertIn("events", cat.datasets())
            self.assertNotIn("history_events", cat.datasets())
            spec = cat.describe("events")
            self.assertEqual(spec["key"], ["game_id", "source_order"])
            self.assertIn("score_home", {c["name"] for c in spec["fields"]})
            scan = cat.scan(
                "events",
                columns=["action_id", "period"],
                scope=GameScope(game_id="demo-1"),
            )
            self.assertEqual(
                scan.preview(2),
                [{"action_id": "1", "period": 1}, {"action_id": "2", "period": 2}],
            )
            with self.assertRaises(ValueError):
                cat.scan("events", columns=["not_a_field"])
            with self.assertRaises(ValueError):
                cat.scan("sources", scope=GameScope(season="DEMO"))
            plan = cat.partitions("events")
            self.assertEqual(plan["release_id"], self.version)
            self.assertEqual(sum(p["rows"] for p in plan["files"]), 4)
            self.assertTrue((self.warehouse / plan["files"][0]["path"]).exists())
            receipt = scan.export(self.root / "subset")
            self.assertEqual(receipt["rows"], 4)
            self.assertEqual(receipt["columns"], ["action_id", "period"])
            self.assertEqual(receipt["scope"], {"game_id": "demo-1"})

    def test_instants_are_timezone_aware_and_sources_resolve(self):
        with Catalog(self.warehouse) as cat:
            row = cat.scan("games", columns=["tip_at", "source_sha256"]).preview(1)[0]
            self.assertIsNotNone(row["tip_at"].utcoffset())
            self.assertEqual(
                cat.source(row["source_sha256"])["observations"][0]["provider"],
                "synthetic",
            )

    def test_coverage_counts_unassessed_against_schedule(self):
        with Catalog(self.warehouse, self.version) as cat:
            self.assertEqual(
                cat.coverage("events", "synthetic")["counts"],
                {"verified": 1, "missing": 1},
            )
            self.assertEqual(
                cat.coverage("events", "another source")["counts"], {"unassessed": 2}
            )
            self.assertEqual(
                cat.coverage("events", "synthetic", GameScope(start=date(2030, 1, 1)))[
                    "expected"
                ],
                0,
            )

    def test_old_release_remains_pinned_after_a_new_build(self):
        inputs = self.root / "new"
        demo(inputs)
        path = inputs / "events.ndjson"
        path.write_text(path.read_text().replace("period_end", "end"))
        with Catalog(self.warehouse) as old:
            self.assertNotEqual(build(inputs, self.warehouse), old.release_id)
            self.assertEqual(
                old.scan("events", columns=["kind"]).preview(1)[0]["kind"], "period_end"
            )
