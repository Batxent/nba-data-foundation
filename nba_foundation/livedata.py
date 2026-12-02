"""Offline adapter for NBA scheduleleaguev2 and paired LiveData JSON."""

import gzip
import hashlib
import json
import re
from contextlib import ExitStack
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo


class Partition:
    """Write one bounded partition per table without retaining a season in RAM."""

    def __init__(self, path, name):
        self.path, self.name = Path(path), name
        self.stack = ExitStack()
        self.files = {}
        self.sources = set()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return self.stack.__exit__(*exc)

    def put(self, table, row):
        if table not in self.files:
            folder = self.path / table
            folder.mkdir(parents=True, exist_ok=True)
            out = self.stack.enter_context(
                (folder / (self.name + ".ndjson.gz")).open("xb")
            )
            self.files[table] = self.stack.enter_context(
                gzip.GzipFile(
                    filename="", fileobj=out, mode="wb", mtime=0, compresslevel=1
                )
            )
        self.files[table].write(
            (json.dumps(row, separators=(",", ":"), allow_nan=False) + "\n").encode()
        )

    def source(self, sha, provider, locator, received=None):
        key = sha, locator
        if key not in self.sources:
            self.sources.add(key)
            self.put(
                "sources",
                dict(
                    source_sha256=sha,
                    provider=provider,
                    locator=locator,
                    received_at=received,
                ),
            )
        return sha

    def coverage(self, gid, dataset, provider, status, reason=None, sha=None):
        self.put(
            "coverage",
            dict(
                game_id=gid,
                dataset=dataset,
                source=provider,
                status=status,
                reason=reason,
                source_sha256=sha,
            ),
        )


def event_rows(game, stream, box, sha):
    gid = game["game_id"]
    actions = stream["actions"]
    periods = int(box["period"])
    if stream["gameId"] != gid or box["gameId"] != gid or int(box["gameStatus"]) != 3:
        raise ValueError(f"{gid}: final identity mismatch")
    if periods < 4 or {int(a["period"]) for a in actions} != set(range(1, periods + 1)):
        raise ValueError(f"{gid}: incomplete periods")
    for side in ("home", "away"):
        team = box[side + "Team"]
        if (
            str(team["teamId"]) != game[side + "_id"]
            or int(team["score"]) != game[side + "_score"]
            or int(actions[-1]["score" + side.title()]) != game[side + "_score"]
        ):
            raise ValueError(f"{gid}: {side} identity or final score differs")
    return [
        dict(
            game_id=gid,
            source_order=i,
            action_id=str(a["actionNumber"]),
            period=a["period"],
            clock=a["clock"],
            kind=a["actionType"],
            subtype=a.get("subType"),
            team_id=a.get("teamId"),
            player_id=a.get("personId"),
            possession_team=a.get("possession"),
            score_home=a["scoreHome"],
            score_away=a["scoreAway"],
            description=a.get("description"),
            x=a.get("x"),
            y=a.get("y"),
            source_sha256=sha,
        )
        for i, a in enumerate(actions, 1)
    ]


BOX = dict(
    points="points",
    fgm="fieldGoalsMade",
    fga="fieldGoalsAttempted",
    three_m="threePointersMade",
    three_a="threePointersAttempted",
    ftm="freeThrowsMade",
    fta="freeThrowsAttempted",
    offensive_rebounds="reboundsOffensive",
    rebounds="reboundsTotal",
    assists="assists",
    turnovers="turnovers",
)


def box_rows(game, box, sha):
    teams, players = [], []
    for side in ("home", "away"):
        team = box[side + "Team"]
        base = dict(
            game_id=game["game_id"], team_id=str(team["teamId"]), source_sha256=sha
        )
        line = {k: team["statistics"][v] for k, v in BOX.items()}
        group = []
        for player in team["players"]:
            stats = player["statistics"]
            clock = re.fullmatch(
                r"PT(?:(\d+)M)?(?:(\d+(?:\.\d+)?)S)?", stats["minutes"]
            )
            if not clock:
                raise ValueError(f"Unknown minutes: {stats['minutes']}")
            minutes = int(clock[1] or 0) + float(clock[2] or 0) / 60
            group.append(
                dict(
                    **base,
                    player_id=str(player["personId"]),
                    name=player["name"],
                    minutes=minutes,
                    **{k: stats[v] for k, v in BOX.items()},
                )
            )
        if line["points"] != game[side + "_score"] or any(
            sum(p[k] for p in group) != line[k]
            for k in ("points", "fgm", "fga", "three_m", "three_a", "ftm", "fta")
        ):
            raise ValueError("player and team scoring totals disagree")
        teams.append(dict(**base, **line))
        players.extend(group)
    return teams, players


def convert(schedule, feeds, inputs):
    raw = schedule.read_bytes()
    origin = hashlib.sha256(raw).hexdigest()
    league = json.loads(raw)["leagueSchedule"]
    if str(league["leagueId"]) != "00":
        raise ValueError("Expected NBA schedule")
    season = league["seasonYear"]
    if not re.fullmatch(r"\d{4}-\d{2}", season):
        raise ValueError("Invalid season")
    inputs.mkdir(parents=True, exist_ok=False)
    with Partition(inputs, season) as part:
        part.source(origin, "NBA schedule", "schedule:" + season)
        for day in league["gameDates"]:
            for row in day["games"]:
                gid = row["gameId"]
                stage = {"002": "regular", "004": "playoffs"}.get(gid[:3])
                if not stage or int(row["gameStatus"]) != 3:
                    continue
                if not re.fullmatch(r"\d{10}", gid):
                    raise ValueError("Invalid NBA game ID")
                tip = datetime.fromisoformat(
                    row["gameDateTimeUTC"].replace("Z", "+00:00")
                )
                if tip.utcoffset() is None:
                    raise ValueError("Missing UTC offset")
                game = dict(
                    game_id=gid,
                    season=season,
                    stage=stage,
                    tip_at=tip.isoformat(),
                    game_date=str(tip.astimezone(ZoneInfo("America/New_York")).date()),
                    source_sha256=origin,
                )
                for side in ("home", "away"):
                    team = row[side + "Team"]
                    game.update(
                        {
                            side + "_id": str(team["teamId"]),
                            side + "_score": int(team["score"]),
                        }
                    )
                part.put("games", game)
                sha = {}
                try:
                    pair = {}
                    for key in ("playbyplay", "boxscore"):
                        filename = key + "_" + gid + ".json"
                        body = (feeds / filename).read_bytes()
                        sha[key] = part.source(
                            hashlib.sha256(body).hexdigest(), "NBA LiveData", filename
                        )
                        pair[key] = json.loads(body)["game"]
                    events = event_rows(
                        game, pair["playbyplay"], pair["boxscore"], sha["playbyplay"]
                    )
                    teams, players = box_rows(game, pair["boxscore"], sha["boxscore"])
                except (
                    FileNotFoundError,
                    ValueError,
                    TypeError,
                    KeyError,
                    IndexError,
                ) as error:
                    status = (
                        "missing"
                        if isinstance(error, FileNotFoundError)
                        else "rejected"
                    )
                    for table, source in (
                        ("events", "playbyplay"),
                        ("team_game", "boxscore"),
                        ("player_game", "boxscore"),
                    ):
                        part.coverage(
                            gid,
                            table,
                            "NBA LiveData",
                            status,
                            str(error),
                            sha.get(source),
                        )
                    continue
                for table, rows, source in (
                    ("events", events, "playbyplay"),
                    ("team_game", teams, "boxscore"),
                    ("player_game", players, "boxscore"),
                ):
                    for record in rows:
                        part.put(table, record)
                    part.coverage(
                        gid, table, "NBA LiveData", "verified", sha=sha[source]
                    )
