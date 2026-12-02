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


def demo_training(path):
    """Eight fictional two-game slates with evidenced final/report receipt times."""
    from datetime import date, timedelta
    from .ingest import Partition

    path.mkdir(parents=True, exist_ok=False)
    teams = ("red", "blue", "gold", "lime")
    with Partition(path, "fictional-season") as part:
        for index in range(8):
            day = str(date(2020, 1, 2) + timedelta(days=index))
            for match in range(2):
                gid = f"fixture-{index + 1}-{match + 1}"
                h, a = teams[2 * match : 2 * match + 2]
                if index % 2:
                    h, a = a, h
                game = dict(
                    game_id=gid,
                    season="DEMO",
                    stage="regular",
                    game_date=day,
                    tip_at=day + "T18:00:00Z",
                    home_id=h,
                    away_id=a,
                    home_score=102 if (index + match) % 2 else 98,
                    away_score=100,
                )
                raw = json.dumps(game, sort_keys=True).encode()
                sha = part.source(
                    hashlib.sha256(raw).hexdigest(),
                    "synthetic",
                    "fixture:" + gid,
                    day + "T20:30:00Z",
                )
                part.put("games", {**game, "source_sha256": sha})
                part.coverage(gid, "outcome", "synthetic", "verified", sha=sha)
                report = hashlib.sha256(
                    ("fictional injury bulletin " + gid).encode()
                ).hexdigest()
                received = day + (
                    "T18:30:00Z" if (index + match) % 3 == 0 else "T16:30:00Z"
                )
                part.source(report, "synthetic", "report:" + gid, received)
                part.put(
                    "injury_reports",
                    dict(
                        game_id=gid,
                        source_sha256=report,
                        published_at=day + "T16:00:00Z",
                        received_at=received,
                    ),
                )
                part.coverage(
                    gid, "injury_reports", "synthetic", "verified", sha=report
                )
