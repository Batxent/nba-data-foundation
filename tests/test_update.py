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
            feeds["boxscore_0022500003.json"]["period"] = 2
            with self.assertRaises(ValueError):
                update(out, date(2026, 1, 1))
            self.assertEqual(verify(out), second["release"])
