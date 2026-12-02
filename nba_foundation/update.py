"""Publish a coverage-aware revision of the current official NBA schedule."""

import os
import hashlib
import json
import re
import tempfile
from datetime import datetime, timedelta, timezone
from time import perf_counter, time
from collections import defaultdict
from uuid import uuid4
from pathlib import Path
from curl_cffi import requests
from zoneinfo import ZoneInfo

import duckdb
from filelock import FileLock

from .livedata import box_rows, event_rows
from .ingest import Partition, normalized
from .release import _build, frozen
from .storage import catalog_access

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


DATASETS = ("team_game", "player_game", "events")
PROVIDER = "NBA LiveData"
PRODUCER = "nba-foundation/livedata-0.4.0"


class DownloadError(Exception):
    pass


def capture(url, cache):
    try:
        raw = fetch(url)
    except OSError as exc:
        raise DownloadError(str(exc)) from exc
    sha = hashlib.sha256(raw).hexdigest()
    received = datetime.now(timezone.utc).isoformat()
    if cache is not None:
        cache.mkdir(parents=True, exist_ok=True)
        # Stage on the cache filesystem, including for an external cache volume.
        with tempfile.NamedTemporaryFile(dir=cache) as staged:
            staged.write(raw)
            staged.flush()
            with FileLock(cache / ".cache.lock"):
                try:
                    os.link(staged.name, cache / sha)
                except FileExistsError:
                    read_cached(cache, sha)
    return raw, (sha, url, received)


def read_cached(cache, sha):
    path = cache / sha
    raw = path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != sha:
        raise RuntimeError(f"Corrupt raw object {sha}")
    path.touch()
    return raw


def expire_raw(cache, days):
    if days < 1:
        raise ValueError("Raw retention must be at least one day")
    cache.mkdir(parents=True, exist_ok=True)
    cutoff = time() - days * 86400
    with FileLock(cache / ".cache.lock"):
        for path in cache.iterdir():
            if (
                re.fullmatch(r"[a-f0-9]{64}", path.name)
                and path.stat().st_mtime < cutoff
            ):
                path.unlink()


def inventory(out):
    games, coverage, sources = {}, defaultdict(dict), {}
    if not (out / "CURRENT").exists():
        return None, None, games, coverage, sources
    version, base = frozen(out)
    with (
        catalog_access(
            out / "releases" / version,
            lambda path: duckdb.connect(str(path), read_only=True),
        ) as connection,
        connection as db,
    ):
        fields = [r[0] for r in db.execute("DESCRIBE games").fetchall()]
        for row in db.execute("SELECT * FROM games").fetchall():
            game = dict(zip(fields, row))
            games[game["game_id"]] = game
        for gid, dataset, source, status, reason, sha in db.execute(
            "SELECT game_id,dataset,source,status,reason,source_sha256 FROM coverage "
            "WHERE dataset IN ('events','team_game','player_game')"
        ).fetchall():
            coverage[gid][dataset, source] = (status, reason, sha)
        sources.update(
            {
                (sha, url): ts
                for sha, url, ts in db.execute(
                    "SELECT source_sha256, locator, received_at FROM sources"
                ).fetchall()
            }
        )
    return version, base, games, coverage, sources


def available(coverage, dataset):
    return any(
        d == dataset and info[0] == "verified" for (d, _), info in coverage.items()
    )


def assessments(game, base_url, cache, cached, sources):
    gid = game["game_id"]
    bodies, refs, errors = {}, {}, {}
    for key in ("boxscore", "playbyplay"):
        try:
            url = f"{base_url}/liveData/{key}/{key}_{gid}.json"
            sha = cached.get(key)
            raw = None
            if sha and cache and (sha, url) in sources:
                with FileLock(cache / ".cache.lock"):
                    if (cache / sha).is_file():
                        raw = read_cached(cache, sha)
                        refs[key] = (sha, url, sources[sha, url])
            if raw is None:
                raw, refs[key] = capture(url, cache)
            bodies[key] = json.loads(raw)["game"]
        except DownloadError as exc:
            errors[key] = ("missing", str(exc))
        except (ValueError, KeyError, TypeError) as exc:
            errors[key] = ("rejected", str(exc))
    rows, states = {}, {}
    for dataset in ("box", "events"):
        required = ("boxscore",) if dataset == "box" else ("boxscore", "playbyplay")
        affected = DATASETS[:2] if dataset == "box" else ("events",)
        problem = next((errors[k] for k in required if k in errors), None)
        sha = refs[required[-1]][0] if required[-1] in refs else None
        if not problem:
            try:
                box = bodies["boxscore"]
                if (
                    box["gameId"] != gid
                    or int(box["gameStatus"]) != 3
                    or int(box["period"]) < 4
                ):
                    raise ValueError("Incomplete final box or identity mismatch")
                for side in ("home", "away"):
                    team = box[side + "Team"]
                    if (
                        str(team["teamId"]) != game[side + "_id"]
                        or int(team["score"]) != game[side + "_score"]
                    ):
                        raise ValueError("Box differs from scheduled final")
                if dataset == "box":
                    teams, players = box_rows(game, box, sha)
                    if (
                        len({r["team_id"] for r in teams}) != 2
                        or not players
                        or len({r["player_id"] for r in players}) != len(players)
                    ):
                        raise ValueError("Invalid team or player inventory")
                    groups = (teams, players)
                else:
                    groups = (event_rows(game, bodies["playbyplay"], box, sha),)
                for table, records in zip(affected, groups, strict=True):
                    rows[table] = [normalized(table, r) for r in records]
            except (ValueError, KeyError, IndexError, TypeError, OverflowError) as exc:
                problem = ("rejected", str(exc))
        for table in affected:
            states[table] = (*(problem or ("verified", None)), sha)
    return rows, states, refs


def scheduled_finals(league, since, through, days):
    seen = set()
    for group in league["gameDates"]:
        for row in group["games"]:
            gid = row["gameId"]
            if not re.fullmatch(r"00[24]\d{7}", gid):
                continue
            tip = datetime.fromisoformat(row["gameDateTimeUTC"].replace("Z", "+00:00"))
            if tip.utcoffset() is None:
                raise ValueError(f"{gid}: missing tip offset")
            day = tip.astimezone(EASTERN).date()
            if through and day > through:
                continue
            if int(row["gameStatus"]) != 3:
                if since <= day <= (through or datetime.now(EASTERN).date()):
                    days[str(day)]["not_final"].append(gid)
                continue
            if gid in seen:
                raise ValueError(f"Duplicate scheduled final: {gid}")
            seen.add(gid)
            yield gid, row, tip, day


def merge_datasets(
    part,
    gid,
    prior,
    external,
    rows,
    states,
    refs,
    source,
    replacements,
    refresh_errors,
    existing,
):
    next_states = {t: v for (t, s), v in prior.items() if s == PROVIDER}
    modified = False
    for t, state in states.items():
        if t in external:
            continue
        before = prior.get((t, PROVIDER))
        if before == state:
            continue
        if before and before[0] == "verified" and state[0] != "verified":
            refresh_errors.setdefault(gid, {})[t] = state[1]
            continue
        next_states[t] = state
        modified = True
        if state[0] == "verified":
            if existing:
                replacements[t].add(gid)
            for record in rows[t]:
                part.put(t, record)
    if modified:
        if existing:
            replacements["coverage"].add(gid)
        for ref in refs.values():
            source(ref, PROVIDER)
        for t, (status, reason, sha) in next_states.items():
            part.coverage(gid, t, PROVIDER, status, reason, sha)
    gaps = {
        t: next_states.get(t, ("missing", "unassessed", None))[1]
        for t in DATASETS
        if t not in external and next_states.get(t, ("missing",))[0] != "verified"
    }
    return modified, gaps


def update(
    out,
    since=None,
    base_url=CDN,
    *,
    refresh=False,
    raw_cache=None,
    cache_raw=True,
    through=None,
    raw_retention_days=None,
):
    started = perf_counter()
    out.mkdir(parents=True, exist_ok=True)
    cache = (
        ((raw_cache / "nba-source-bodies-v1") if raw_cache else out / "raw")
        if cache_raw
        else None
    )
    if raw_retention_days is not None:
        if cache is None:
            raise ValueError("Raw retention requires a raw cache")
        expire_raw(cache, raw_retention_days)
    version, base, games, coverage, sources = inventory(out)
    yesterday = datetime.now(EASTERN).date() - timedelta(days=1)
    explicit = since is not None
    since = since or min(
        yesterday, max((g["game_date"] for g in games.values()), default=yesterday)
    )
    if through is not None and through < since:
        raise ValueError("--through precedes --since")
    base_url = base_url.rstrip("/")
    replacements = defaultdict(set)
    days = defaultdict(
        lambda: {"expected": [], "verified": [], "pending": {}, "not_final": []}
    )
    if since == through or since == yesterday:
        days[str(since)]
    added, repaired, refresh_errors = [], [], {}
    with tempfile.TemporaryDirectory(dir=out) as folder:
        tmp = Path(folder)
        raw, schedule = capture(base_url + "/staticData/scheduleLeagueV2_1.json", cache)
        league = json.loads(raw)["leagueSchedule"]
        season = league["seasonYear"]
        if str(league["leagueId"]) != "00" or not re.fullmatch(r"\d{4}-\d{2}", season):
            raise ValueError("Invalid NBA schedule")
        inputs = tmp / "inputs"
        changed = False
        with Partition(inputs, "update-" + uuid4().hex) as part:

            def source(ref, provider):
                sha, locator, received = ref
                if (sha, locator) not in sources:
                    part.source(sha, provider, locator, received)
                    sources[sha, locator] = received

            for gid, row, tip, day in scheduled_finals(league, since, through, days):
                old = games.get(gid)
                prior = coverage[gid]
                complete = all(available(prior, t) for t in DATASETS)
                if day < since and (explicit or old is None or complete):
                    continue
                report = days[str(day)]
                report["expected"].append(gid)
                if complete and not refresh:
                    report["verified"].append(gid)
                    continue
                game = dict(
                    game_id=gid,
                    season=season,
                    stage="regular" if gid.startswith("002") else "playoffs",
                    tip_at=tip.isoformat(),
                    game_date=str(day),
                    source_sha256=schedule[0],
                )
                for side in ("home", "away"):
                    game[side + "_id"] = str(row[side + "Team"]["teamId"])
                    game[side + "_score"] = int(row[side + "Team"]["score"])
                score_change = old and any(
                    game[k] != old[k]
                    for k in ("home_id", "away_id", "home_score", "away_score")
                )
                cached = {}
                if not refresh and not score_change:
                    for feed, dataset in (
                        ("boxscore", "team_game"),
                        ("playbyplay", "events"),
                    ):
                        state = prior.get((dataset, PROVIDER))
                        if state and state[0] == "verified":
                            cached[feed] = state[2]
                rows, states, refs = assessments(game, base_url, cache, cached, sources)
                bad = {t: v[1] for t, v in states.items() if v[0] != "verified"}
                external = {
                    t
                    for (t, s), v in prior.items()
                    if s != PROVIDER and v[0] == "verified"
                }
                if score_change and (bad or external):
                    refresh_errors[gid] = bad or {
                        "games": "Conflicting verified source requires reconciliation"
                    }
                    if complete:
                        report["verified"].append(gid)
                    else:
                        report["pending"][gid] = refresh_errors[gid]
                    continue
                schedule_revision = old and (
                    old["tip_at"] != tip
                    or old["game_date"] != day
                    or old["season"] != season
                    or old["stage"] != game["stage"]
                )
                if old is None or score_change or schedule_revision:
                    if old:
                        replacements["games"].add(gid)
                        game["espn_id"] = old["espn_id"]
                    source(schedule, "NBA schedule")
                    part.put("games", game)
                    changed = True
                modified, gaps = merge_datasets(
                    part,
                    gid,
                    prior,
                    external,
                    rows,
                    states,
                    refs,
                    source,
                    replacements,
                    refresh_errors,
                    old is not None,
                )
                changed |= modified
                if gaps:
                    report["pending"][gid] = gaps
                else:
                    report["verified"].append(gid)
                    if old is None:
                        added.append(gid)
                    elif not complete:
                        repaired.append(gid)
        staged_at = perf_counter()
        metrics = {}
        with FileLock(out / ".publish.lock"):
            current = (
                (out / "CURRENT").read_text().strip()
                if (out / "CURRENT").exists()
                else None
            )
            if current != version:
                raise ValueError("Warehouse changed during download; retry update")
            if changed:
                version = _build(
                    inputs,
                    out,
                    base=base,
                    replacements=replacements,
                    producer=PRODUCER,
                    metrics=metrics,
                )
        return dict(
            release=version,
            since=str(since),
            through=str(through) if through else None,
            schedule_season=season,
            added_games=added,
            repaired_games=repaired,
            days=dict(days),
            refresh_errors=refresh_errors,
            build=metrics,
            seconds={
                "prepare": round(staged_at - started, 3),
                "publish": round(perf_counter() - staged_at, 3),
            },
        )
