"""Freeze typed local inputs into portable, immutable Parquet releases."""

import hashlib
import json
import os
import re
import shutil
import sys
import subprocess
import tempfile
from time import perf_counter
from pathlib import Path

from filelock import FileLock

import duckdb

from .storage import INDEX, unpack
from .history import add_history
from .schema import KEYS, TABLES, VIEWS

FORMAT = 1
# v0.4.0 and v0.5.0 use identical relational build rules.
V040_RULES = "eedc9345c310ceec7e12c2df856338b409619a5f1143d583a65ba29a1335f35e"
SHA = re.compile("[0-9a-f]{64}")


def checksum(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def literal(value):
    return "'" + str(value).replace("'", "''") + "'"


def encoded(value):
    return (json.dumps(value, sort_keys=True, indent=2) + "\n").encode()


def frozen(out, version=None):
    if version is None:
        version = (out / "CURRENT").read_text().strip()
    if not SHA.fullmatch(version):
        raise ValueError("Invalid release ID")
    data = (out / "releases" / version / "manifest.json").read_bytes()
    if hashlib.sha256(data).hexdigest() != version:
        raise ValueError("Manifest checksum mismatch")
    manifest = json.loads(data)
    if manifest["format"] != FORMAT or set(manifest["tables"]) != set(TABLES) | {
        "history_events"
    }:
        raise ValueError("Unsupported catalog format or table set")
    return version, manifest


def object_path(out, entry):
    sha = entry["sha256"]
    if not SHA.fullmatch(sha):
        raise ValueError("Invalid object ID")
    return out / "objects" / (sha + ".parquet")


def rule_digest():
    folder = Path(__file__).parent
    sha = hashlib.sha256()
    for name in ("schema.py", "history.py", "release.py"):
        sha.update((folder / name).read_bytes())
    return sha.hexdigest()


def verify(out, version=None, *, catalog=True):
    version, manifest = frozen(out, version)
    for parts in manifest["tables"].values():
        for entry in parts:
            path = object_path(out, entry)
            if checksum(path) != entry["sha256"]:
                raise ValueError(f"Object checksum mismatch: {path.name}")
    if catalog:
        folder = out / "releases" / version
        try:
            actual = checksum(folder / "catalog.duckdb")
        except FileNotFoundError:
            unpack(folder)
        else:
            if actual != (folder / "catalog.sha256").read_text().strip():
                raise ValueError("Catalog checksum mismatch")
    return version


def load_database(out, tables, database):
    with duckdb.connect(str(database)) as db:
        db.execute("SET threads=2; SET memory_limit='512MB'; SET TimeZone='UTC'")
        for table, columns in TABLES.items():
            db.execute(f"CREATE TABLE {table} ({columns}, PRIMARY KEY ({KEYS[table]}))")
            for part in tables[table]:
                db.execute(
                    f"INSERT INTO {table} BY NAME SELECT * FROM read_parquet(?)",
                    [str(object_path(out, part))],
                )
        validate_database(db)
        parts = tables["history_events"]
        if parts:
            files = [str(object_path(out, p)) for p in parts]
            add_history(db, parts, files)
        db.execute(VIEWS)
        db.execute("ANALYZE")


def validate_database(db):
    for table in set(TABLES) - {"games", "sources"}:
        if db.execute(
            f"SELECT count(*) FROM {table} ANTI JOIN games USING(game_id)"
        ).fetchone()[0]:
            raise ValueError(f"{table} contains an unknown game")
    bad = db.execute("""SELECT game_id FROM games WHERE season IS NULL OR stage IS NULL OR
        game_date IS NULL OR home_id IS NULL OR away_id IS NULL OR home_id=away_id
        UNION ALL SELECT game_id FROM coverage WHERE status IS NULL OR status NOT IN
        ('verified','rejected','missing','not_applicable') OR
        (status<>'verified' AND coalesce(reason,'')='') LIMIT 1""").fetchone()
    if bad:
        raise ValueError(f"Invalid game or coverage record: {bad}")
    for table in set(TABLES) - {"sources"}:
        if db.execute(f"""SELECT count(*) FROM {table} t WHERE source_sha256 IS NOT NULL AND
            NOT EXISTS (SELECT 1 FROM sources s WHERE s.source_sha256=t.source_sha256)""").fetchone()[
            0
        ]:
            raise ValueError(f"{table} contains an unknown source")
    if db.execute(
        "SELECT count(*) FROM games g WHERE NOT EXISTS (SELECT 1 FROM coverage c WHERE g.game_id=c.game_id)"
    ).fetchone()[0]:
        raise ValueError("Game missing its coverage declaration")
    for table in ("team_game", "player_game", "events", "injury_reports"):
        mismatch = db.execute(
            f"""
            WITH actual AS (SELECT DISTINCT game_id FROM {table}),
            declared AS (SELECT DISTINCT game_id FROM coverage WHERE dataset=? AND status='verified')
            SELECT game_id FROM declared ANTI JOIN actual USING(game_id)
            LIMIT 1""",
            [table],
        ).fetchone()
        if mismatch:
            raise ValueError(f"{table} declared verified without rows: {mismatch[0]}")
    bad_final = db.execute("""
        WITH ends AS (SELECT game_id,count(DISTINCT period) n,min(period) first_period,
          max(period) last_period,arg_max(score_home,source_order) h,
          arg_max(score_away,source_order) a FROM events GROUP BY game_id)
        SELECT game_id FROM ends JOIN games USING(game_id)
        WHERE first_period<>1 OR n<>last_period OR n<4 OR h IS DISTINCT FROM home_score OR
        a IS DISTINCT FROM away_score LIMIT 1""").fetchone()
    if bad_final:
        raise ValueError(f"Event periods or final score differ: {bad_final[0]}")


def restore(out, version, database):
    version = verify(out, version, catalog=False)
    _, manifest = frozen(out, version)
    folder = out / "releases" / version
    database.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=database.parent) as tmp:
        staged = Path(tmp) / "catalog.duckdb"
        if (folder / INDEX).exists() and not (folder / "catalog.duckdb").exists():
            with staged.open("xb") as output:
                unpack(folder, output)
        else:
            if (
                manifest["rules_sha256"] not in (rule_digest(), V040_RULES)
                or manifest["duckdb"] != duckdb.__version__
            ):
                raise ValueError(
                    "Restore requires the original catalog rules and DuckDB version"
                )
            load_database(out, manifest["tables"], staged)
        os.link(staged, database)  # exclusive publish, including concurrent restores
    return database


def freeze_part(db, table, path, temp, out):
    src = checksum(path)
    if table == "history_events":
        shutil.copyfile(path, temp)
        if checksum(temp) != src:
            raise ValueError("Parquet source changed while copying")
    else:
        cols = dict(field.split() for field in TABLES[table].split(", "))
        typed = (
            "{" + ",".join(literal(k) + ":" + literal(v) for k, v in cols.items()) + "}"
        )
        db.execute(
            f"""COPY (SELECT * FROM read_json(?,format='newline_delimited',columns={typed})
                   ORDER BY {KEYS[table]}) TO {literal(temp)} (FORMAT PARQUET, COMPRESSION ZSTD)""",
            [str(path)],
        )
        if checksum(path) != src:
            raise ValueError("Input changed during build")
    return store_part(db, temp, out, path.name, src)


def store_part(db, temp, out, name, src):
    result = {
        "sha256": checksum(temp),
        "input_sha256": src,
        "partition": name,
        "rows": db.execute(
            "SELECT count(*) FROM read_parquet(?)", [str(temp)]
        ).fetchone()[0],
    }
    obj = object_path(out, result)
    try:
        os.link(temp, obj)
    except FileExistsError:
        if checksum(obj) != result["sha256"]:
            raise ValueError(f"Corrupt existing object {obj.name}")
    temp.unlink()
    return result


def build(inputs, out):
    out.mkdir(parents=True, exist_ok=True)
    with FileLock(out / ".publish.lock"):
        return _build(inputs, out)


def replacement_filter(table):
    predicate = "game_id IN (SELECT unnest(?))"
    if table == "coverage":
        predicate += " AND source='NBA LiveData' AND dataset IN ('events','team_game','player_game')"
    return predicate


def retain_parts(db, out, table, parts, replaced, temp):
    if not replaced:
        return list(parts)
    keep = []
    predicate = replacement_filter(table)
    for entry in parts:
        source = object_path(out, entry)
        args = [str(source), sorted(replaced)]
        count = db.execute(
            f"SELECT count(*) FROM read_parquet(?) WHERE {predicate}", args
        ).fetchone()[0]
        if count and checksum(source) != entry["sha256"]:
            raise ValueError(f"Corrupt base object {source.name}")
        if count == 0:
            keep.append(entry)
        elif count < entry["rows"]:
            db.execute(
                f"COPY (SELECT * FROM read_parquet(?) WHERE NOT ({predicate}) ORDER BY {KEYS[table]}) "
                f"TO {literal(temp)} (FORMAT PARQUET, COMPRESSION ZSTD)",
                args,
            )
            keep.append(store_part(db, temp, out, entry["partition"], checksum(temp)))
    return keep


def copy_catalog(source, dest):
    # APFS and reflink-enabled Linux filesystems can share unchanged database pages.
    if sys.platform in ("darwin", "linux") and shutil.which("cp"):
        flag = "-c" if sys.platform == "darwin" else "--reflink=always"
        if (
            subprocess.run(
                ["cp", flag, "--", str(source), str(dest)], capture_output=True
            ).returncode
            == 0
        ):
            return
    shutil.copyfile(source, dest)


def _build(inputs, out, *, base=None, replacements=None, producer=None, metrics=None):
    if metrics is None:
        metrics = {}
    (out / "objects").mkdir(parents=True, exist_ok=True)
    (out / "releases").mkdir(exist_ok=True)
    tables = {}
    previous = {}
    if (out / "CURRENT").exists():
        previous_id, current = frozen(out)
        if current["duckdb"] == duckdb.__version__ and current["rules_sha256"] in (
            rule_digest(),
            V040_RULES,
        ):
            previous = {
                (t, e["partition"], e["input_sha256"]): e
                for t, parts in current["tables"].items()
                for e in parts
            }
    with tempfile.TemporaryDirectory(dir=out) as tmp, duckdb.connect() as db:
        tmp = Path(tmp)
        db.execute("SET threads=1; SET TimeZone='UTC'")
        additions = {}
        for table in [*TABLES, "history_events"]:
            pattern = "*.parquet" if table == "history_events" else "*.ndjson*"
            paths = sorted((inputs / table).glob(pattern))
            if (inputs / (table + ".ndjson")).exists():
                paths.append(inputs / (table + ".ndjson"))
            replaced = (replacements or {}).get(table, set())
            parts = (
                retain_parts(
                    db,
                    out,
                    table,
                    base["tables"][table],
                    replaced,
                    tmp / "kept.parquet",
                )
                if base
                else []
            )
            additions[table] = []
            for p in paths:
                key = (table, p.name, checksum(p))
                entry = previous.get(key)
                if entry is None:
                    entry = freeze_part(db, table, p, tmp / "part.parquet", out)
                elif checksum(object_path(out, entry)) != entry["sha256"]:
                    raise ValueError("Corrupt previously published object")
                parts.append(entry)
                additions[table].append(entry)
            tables[table] = parts
        if not sum(p["rows"] for p in tables["games"]):
            raise ValueError("Empty fixture inventory")
        manifest = encoded(
            {
                "format": FORMAT,
                **({"producer": producer} if producer else {}),
                "rules_sha256": rule_digest(),
                "duckdb": duckdb.__version__,
                "tables": tables,
            }
        )
        version = hashlib.sha256(manifest).hexdigest()
        dest = out / "releases" / version
        if not dest.exists():
            staged = tmp / "release"
            staged.mkdir()
            database = staged / "catalog.duckdb"
            started = perf_counter()
            if base and previous and not additions["history_events"]:
                old = out / "releases" / previous_id
                metrics["mode"] = "incremental"
                copy_catalog(old / "catalog.duckdb", database)
                if checksum(database) != (old / "catalog.sha256").read_text().strip():
                    raise ValueError("Base catalog checksum mismatch")
                with duckdb.connect(str(database)) as conn:
                    for table, ids in (replacements or {}).items():
                        conn.execute(
                            f"DELETE FROM {table} WHERE {replacement_filter(table)}",
                            [sorted(ids)],
                        )
                    for table, entries in additions.items():
                        for entry in entries:
                            conn.execute(
                                f"INSERT INTO {table} BY NAME SELECT * FROM read_parquet(?)",
                                [str(object_path(out, entry))],
                            )
                    validate_database(conn)
            else:
                metrics["mode"] = "full"
                load_database(out, tables, database)
            metrics["catalog_seconds"] = round(perf_counter() - started, 3)
            metrics["catalog_bytes"] = database.stat().st_size
            (staged / "manifest.json").write_bytes(manifest)
            (staged / "catalog.sha256").write_text(
                checksum(staged / "catalog.duckdb") + "\n"
            )
            try:
                staged.rename(dest)
            except OSError:
                if not dest.is_dir():
                    raise
        if not (dest / "catalog.duckdb").exists():
            with (tmp / "rehydrated.duckdb").open("xb") as output:
                unpack(dest, output)
            os.replace(tmp / "rehydrated.duckdb", dest / "catalog.duckdb")
        started = perf_counter()
        verify(out, version)
        metrics["verify_seconds"] = round(perf_counter() - started, 3)
        pointer = tmp / "CURRENT"
        pointer.write_text(version + "\n")
        os.replace(pointer, out / "CURRENT")
    return version
