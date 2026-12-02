import unittest
from nba_foundation.livedata import event_rows


class EventTests(unittest.TestCase):
    def test_incomplete_periods_and_swapped_scores_fail(self):
        game = dict(game_id="g", home_id="1", away_id="2", home_score=12, away_score=14)
        box = dict(
            gameId="g",
            period=4,
            gameStatus=3,
            homeTeam=dict(teamId=1, score=12),
            awayTeam=dict(teamId=2, score=14),
        )
        actions = [
            dict(
                period=i,
                scoreHome="12",
                scoreAway="14",
                clock="PT00M00S",
                actionType="period",
                actionNumber=i,
            )
            for i in range(1, 5)
        ]
        stream = dict(gameId="g", actions=actions)
        self.assertEqual(len(event_rows(game, stream, box, "a" * 64)), 4)
        actions[3]["scoreHome"] = "14"
        with self.assertRaises(ValueError):
            event_rows(game, stream, box, "a" * 64)
        actions.pop()
        with self.assertRaises(ValueError):
            event_rows(game, stream, box, "a" * 64)
