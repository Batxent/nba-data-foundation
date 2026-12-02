"""Append newly completed games from the current official NBA schedule."""

import hashlib
import json
import re
import tempfile
from datetime import datetime, timedelta
from pathlib import Path
from curl_cffi import requests
from zoneinfo import ZoneInfo

import duckdb
from filelock import FileLock

from .livedata import convert
from .release import _build, frozen

CDN = "https://cdn.nba.com/static/json"
EASTERN = ZoneInfo("America/New_York")


def fetch(url):
    try:
        response = requests.get(
            url,
            impersonate="chrome",
            headers={"Referer": "https://www.nba.com/"},
            timeout=30,
        )
        response.raise_for_status()
        return response.content
    except requests.RequestsError as exc:
        raise OSError(f"{url}: {exc}") from exc


def update(out, since=None, base_url=CDN):
    out.mkdir(parents=True, exist_ok=True)
    with FileLock(out / ".publish.lock"), tempfile.TemporaryDirectory(dir=out) as tmp:
        tmp = Path(tmp)
        base_url = base_url.rstrip("/")
        schedule = tmp / "schedule.json"
        raw = fetch(base_url + "/staticData/scheduleLeagueV2_1.json")
        schedule.write_bytes(raw)
        league = json.loads(raw)["leagueSchedule"]
        if str(league["leagueId"]) != "00":
            raise ValueError("Expected NBA schedule")
        origin = hashlib.sha256(raw).hexdigest()
        version = base = None
        existing = set()
        known_schedule = False
        yesterday = datetime.now(EASTERN).date() - timedelta(days=1)
        if (out / "CURRENT").exists():
            version, base = frozen(out)
            with duckdb.connect(
                str(out / "releases" / version / "catalog.duckdb"), read_only=True
            ) as db:
                existing = {
                    row[0] for row in db.execute("SELECT game_id FROM games").fetchall()
                }
                latest = db.execute("SELECT max(game_date) FROM games").fetchone()[0]
                since = since or min(latest, yesterday)
                known_schedule = bool(
                    db.execute(
                        "SELECT 1 FROM sources WHERE source_sha256=? AND locator=?",
                        [origin, "schedule:" + league["seasonYear"]],
                    ).fetchone()
                )
        since = since or yesterday
        selected = []
        for day in league["gameDates"]:
            for row in day["games"]:
                gid = row["gameId"]
                if (
                    gid in existing
                    or not re.fullmatch(r"00[24]\d{7}", gid)
                    or int(row["gameStatus"]) != 3
                ):
                    continue
                tip = datetime.fromisoformat(
                    row["gameDateTimeUTC"].replace("Z", "+00:00")
                )
                if tip.utcoffset() is None:
                    raise ValueError(f"{gid}: missing tip time offset")
                if tip.astimezone(EASTERN).date() >= since:
                    selected.append(gid)
        if selected:
            for gid in selected:
                for kind in ("playbyplay", "boxscore"):
                    name = f"{kind}_{gid}.json"
                    (tmp / name).write_bytes(
                        fetch(f"{base_url}/liveData/{kind}/{name}")
                    )
            batch = hashlib.sha256(",".join(sorted(selected)).encode()).hexdigest()
            inputs = tmp / "inputs"
            convert(
                schedule,
                tmp,
                inputs,
                game_ids=set(selected),
                partition="update-" + batch,
                known_schedule=known_schedule,
                strict=True,
            )
            version = _build(inputs, out, base=base)
        return {"release": version, "since": since.isoformat(), "added_games": selected}
