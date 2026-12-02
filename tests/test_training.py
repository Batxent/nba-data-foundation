import json
import tempfile
import unittest
from datetime import date
from pathlib import Path

import duckdb
from nba_foundation import Catalog, GameScope, build
from nba_foundation.demo import demo
from nba_foundation.training import export_home_win


class TrainingTests(unittest.TestCase):
    def test_asof_features_splits_unknown_clock_and_delayed_revision(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data = root / "inputs"
            demo(data)
            games = [
                json.loads(line)
                for line in (data / "games.ndjson").read_text().splitlines()
            ]
            # Both scores are learned the next week. Use the same home team on the next slate.
            g = dict(
                games[0],
                game_id="later",
                game_date="2020-01-03",
                tip_at="2020-01-03T18:00:00Z",
            )
            unknown = dict(g, game_id="unknown", tip_at=None)
            with (data / "games.ndjson").open("a") as f:
                for row in [g, unknown]:
                    f.write(json.dumps(row) + "\n")
            with (data / "coverage.ndjson").open("a") as f:
                for row in [g, unknown]:
                    f.write(
                        json.dumps(
                            dict(
                                game_id=row["game_id"],
                                dataset="events",
                                source="synthetic",
                                status="missing",
                                reason="no feed",
                            )
                        )
                        + "\n"
                    )
            p = data / "sources.ndjson"
            p.write_text(
                json.dumps(
                    dict(json.loads(p.read_text()), received_at="2020-01-10T00:00:00Z")
                )
                + "\n"
            )
            build(data, root / "wh")
            with Catalog(root / "wh") as cat, duckdb.connect() as db:
                for mode, expected in [("system", 0), ("retrospective", 1)]:
                    out = root / mode
                    receipt = export_home_win(
                        cat,
                        out,
                        GameScope(),
                        train_end=date(2020, 1, 2),
                        validation_end=date(2020, 1, 3),
                        availability=mode,
                    )
                    self.assertEqual(receipt["fit_rows"], 0)
                    self.assertIn("fit_label_policy", receipt)
                    self.assertEqual(receipt["excluded_games"], 1)
                    self.assertEqual(
                        receipt["split_counts"],
                        {"train": 2, "validation": 1, "test": 0},
                    )
                    features = db.read_parquet(str(out / "features.parquet"))
                    self.assertNotIn("home_win", features.columns)
                    self.assertNotIn("home_score", features.columns)
                    self.assertEqual(
                        features.filter("game_id='later'")
                        .project("home_prior_games")
                        .fetchone()[0],
                        expected,
                    )
                    self.assertEqual(
                        features.filter("game_id='demo-1'")
                        .project("has_injury_report")
                        .fetchone()[0],
                        mode == "retrospective",
                    )
                    self.assertEqual(
                        db.read_parquet(str(out / "labels.parquet"))
                        .filter("split='train' AND available_by_split_end")
                        .count("*")
                        .fetchone()[0],
                        0,
                    )

    def test_public_training_example_has_usable_time_ordered_splits(self):
        from nba_foundation.demo import demo_training

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            demo_training(root / "inputs")
            build(root / "inputs", root / "wh")
            with Catalog(root / "wh") as cat:
                receipt = export_home_win(
                    cat,
                    root / "example",
                    train_end=date(2020, 1, 5),
                    validation_end=date(2020, 1, 7),
                )
            self.assertEqual(
                receipt["split_counts"], {"train": 8, "validation": 4, "test": 4}
            )
            self.assertEqual(receipt["fit_rows"], 8)
            with duckdb.connect() as db:
                rows = db.read_parquet(str(root / "example" / "fit_train.parquet"))
                self.assertEqual(
                    rows.aggregate("min(home_win),max(home_win)").fetchone(), (0, 1)
                )
