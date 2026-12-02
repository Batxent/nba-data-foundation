"""Generate fictional fixtures for the public quick start and CI."""

import hashlib
import json


def demo(path):
    path.mkdir(parents=True, exist_ok=False)
    sha = hashlib.sha256(b"fictional basketball fixture v1").hexdigest()
    games = [
        dict(
            game_id=g,
            season="DEMO",
            stage="regular",
            game_date="2020-01-02",
            tip_at="2020-01-02T18:00:00Z",
            home_id=h,
            away_id=a,
            home_score=2,
            away_score=0,
            source_sha256=sha,
        )
        for g, h, a in [("demo-1", "red", "blue"), ("demo-2", "lime", "gold")]
    ]
    tables = {
        "games": games,
        "sources": [dict(source_sha256=sha, provider="synthetic", locator="demo:v1")],
        "coverage": [
            dict(
                game_id=g["game_id"],
                dataset="events",
                source="synthetic",
                status=status,
                reason=reason,
                source_sha256=sha,
            )
            for g, status, reason in zip(
                games, ["verified", "missing"], [None, "fixture has no event feed"]
            )
        ],
        "events": [
            dict(
                game_id="demo-1",
                source_order=n,
                action_id=str(n),
                period=n,
                clock="00:00",
                kind="period_end",
                score_home=2,
                score_away=0,
                source_sha256=sha,
            )
            for n in range(1, 5)
        ],
        "injury_reports": [
            dict(
                game_id="demo-1",
                published_at="2020-01-02T16:30:00Z",
                received_at="2020-01-03T08:00:00Z",
                source_sha256=sha,
            )
        ],
    }
    for table, rows in tables.items():
        (path / (table + ".ndjson")).write_text(
            "".join(json.dumps(r) + "\n" for r in rows)
        )
