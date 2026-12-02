import json
import tempfile
import unittest
from datetime import date
from pathlib import Path
from unittest.mock import patch

from nba_foundation.livedata import BOX
from nba_foundation.release import verify
from nba_foundation.update import update


class UpdateTests(unittest.TestCase):
    def test_append_repeat_and_failed_final(self):
        games = []
        feeds = {}

        def add(gid, day):
            teams = []
            for team_id in (1, 2):
                stats = dict.fromkeys(BOX.values(), 0)
                teams.append(
                    dict(
                        teamId=team_id,
                        score=0,
                        statistics=stats,
                        players=[
                            dict(
                                name="Example",
                                personId=team_id,
                                statistics=dict(stats, minutes="PT48M"),
                            )
                        ],
                    )
                )
            games.append(
                dict(
                    gameId=gid,
                    gameStatus=3,
                    gameDateTimeUTC=f"2026-01-{day}T22:00:00Z",
                    homeTeam=teams[0],
                    awayTeam=teams[1],
                )
            )
            feeds["boxscore_" + gid + ".json"] = dict(
                gameId=gid, gameStatus=3, period=4, homeTeam=teams[0], awayTeam=teams[1]
            )
            feeds["playbyplay_" + gid + ".json"] = dict(
                gameId=gid,
                actions=[
                    dict(
                        period=i,
                        scoreHome="0",
                        scoreAway="0",
                        clock="PT00M00S",
                        actionType="period",
                        actionNumber=i,
                    )
                    for i in range(1, 5)
                ],
            )

        def fetch(url):
            name = url.rsplit("/", 1)[1]
            if name.startswith("schedule"):
                payload = dict(
                    leagueSchedule=dict(
                        leagueId="00",
                        seasonYear="2025-26",
                        gameDates=[dict(games=games)],
                    )
                )
            else:
                if name not in feeds:
                    raise OSError("Feed unavailable")
                payload = dict(game=feeds[name])
            return json.dumps(payload).encode()

        with (
            tempfile.TemporaryDirectory() as tmp,
            patch("nba_foundation.update.fetch", fetch),
        ):
            out = Path(tmp)
            add("0022500001", "01")
            add("0022500002", "02")
            first = update(out, date(2026, 1, 2))
            second = update(out, date(2026, 1, 1))
            self.assertEqual(second["added_games"], ["0022500001"])
            self.assertEqual(
                update(out, date(2026, 1, 1))["release"], second["release"]
            )
            self.assertEqual(verify(out, first["release"]), first["release"])
            add("0022500003", "03")
            missing = feeds.pop("boxscore_0022500003.json")
            for i in range(4, 11):
                add(f"00225000{i:02}", "03")
            partial = update(out, date(2026, 1, 3))
            daily = partial["days"]["2026-01-03"]
            self.assertEqual((len(daily["expected"]), len(daily["verified"])), (8, 7))
            self.assertIn("0022500003", daily["pending"])
            feeds["boxscore_0022500003.json"] = missing
            with patch("nba_foundation.update.fetch", wraps=fetch) as requests:
                repaired = update(out, date(2026, 1, 3))
            self.assertEqual(requests.call_count, 3)
            self.assertEqual(repaired["repaired_games"], ["0022500003"])
            self.assertEqual(len(repaired["days"]["2026-01-03"]["verified"]), 8)
            self.assertEqual(verify(out, partial["release"]), partial["release"])
            from nba_foundation import Catalog

            with Catalog(out, partial["release"]) as catalog:
                self.assertEqual(
                    len(catalog.verified_finals("2025-26", date(2026, 1, 3))), 7
                )
            gid = "0022500003"
            feeds["playbyplay_" + gid + ".json"]["actions"][-1]["description"] = (
                "corrected"
            )
            revised = update(out, date(2026, 1, 3), refresh=True)
            self.assertNotEqual(revised["release"], repaired["release"])
            with Catalog(out) as catalog:
                with catalog.connection() as conn:
                    sha = conn.execute(
                        "SELECT source_sha256 FROM events WHERE game_id=? AND description='corrected'",
                        [gid],
                    ).fetchone()[0]
                observation = catalog.source(sha)["observations"][0]
                self.assertTrue(observation["received_at"])
                self.assertTrue(observation["locator"].endswith(gid + ".json"))
                self.assertTrue((out / "raw" / sha).is_file())
            self.assertEqual(
                update(out, date(2026, 1, 3), refresh=True)["release"],
                revised["release"],
            )

            # A failed refresh must never erase the verified version.
            feeds.pop("playbyplay_" + gid + ".json")
            failed = update(out, date(2026, 1, 3), refresh=True)
            self.assertIn("events", failed["refresh_errors"][gid])
            self.assertEqual(failed["release"], revised["release"])

            # A restored catalog reads the corrected data from immutable partitions alone.
            import duckdb
            from nba_foundation.release import restore

            restored = restore(out, revised["release"], out / "restored.duckdb")
            with duckdb.connect(str(restored), read_only=True) as db:
                self.assertEqual(
                    db.execute(
                        "SELECT count(*) FROM events WHERE description='corrected'"
                    ).fetchone()[0],
                    1,
                )
                self.assertEqual(
                    db.execute("SELECT count(*) FROM games").fetchone()[0], 10
                )

            # A missing play feed leaves the two verified box datasets queryable.
            add("0022500011", "04")
            new_gid = "0022500011"
            name = "playbyplay_" + new_gid + ".json"
            stream = feeds.pop(name)
            partial = update(out, date(2026, 1, 4))
            gaps = partial["days"]["2026-01-04"]["pending"][new_gid]
            self.assertEqual(set(gaps), {"events"})
            with Catalog(out) as catalog:
                self.assertEqual(
                    catalog.verified_finals("2025-26", date(2026, 1, 4))[0]["game_id"],
                    new_gid,
                )
            feeds[name] = stream
            with patch("nba_foundation.update.fetch", wraps=fetch) as requests:
                repaired = update(out, date(2026, 1, 4))
            self.assertEqual(
                requests.call_count, 2
            )  # schedule and previously missing play feed
            self.assertEqual(repaired["repaired_games"], [new_gid])

    def test_concurrent_publication_preserves_winner(self):
        from nba_foundation.demo import demo
        from nba_foundation.release import build

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            warehouse = root / "warehouse"
            demo(root / "inputs")

            def publish_while_download_runs(url):
                build(root / "inputs", warehouse)
                return b'{"leagueSchedule":{"leagueId":"00","seasonYear":"2025-26","gameDates":[]}}'

            with patch("nba_foundation.update.fetch", publish_while_download_runs):
                with self.assertRaisesRegex(ValueError, "changed during download"):
                    update(warehouse)
            self.assertEqual(
                verify(warehouse), (warehouse / "CURRENT").read_text().strip()
            )

    def test_retention_and_unfinished_game(self):
        import os

        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            cache = out / "raw"
            cache.mkdir()
            stale = cache / ("b" * 64)
            stale.write_bytes(b"old")
            os.utime(stale, (1, 1))
            schedule = dict(
                leagueSchedule=dict(
                    leagueId="00",
                    seasonYear="2025-26",
                    gameDates=[
                        dict(
                            games=[
                                dict(
                                    gameId="0022500001",
                                    gameStatus=2,
                                    gameDateTimeUTC="2026-01-03T22:00:00Z",
                                )
                            ]
                        )
                    ],
                )
            )
            with patch(
                "nba_foundation.update.fetch",
                return_value=json.dumps(schedule).encode(),
            ):
                result = update(
                    out,
                    date(2026, 1, 3),
                    through=date(2026, 1, 3),
                    raw_retention_days=7,
                )
            self.assertEqual(result["days"]["2026-01-03"]["not_final"], ["0022500001"])
            self.assertIsNone(result["release"])
            self.assertFalse(stale.exists())
