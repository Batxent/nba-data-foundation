"""Public, release-pinned discovery, coverage and analytical reads."""

import json
import os
from math import isfinite
import tempfile
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from datetime import date
from pathlib import Path

import duckdb

from .release import SHA, checksum, frozen, literal, object_path
from .schema import KEYS
from .storage import catalog_access

API_VERSION = 1

# Documented grains and stable ordering, including optional source-specific relations.
GRAINS = {
    "games": ("one scheduled final", "game_id"),
    "team_game": ("one team's final box score", "game_id, team_id"),
    "player_game": ("one player's final box score", "game_id, player_id"),
    "events": ("one provider action in original order", "game_id, source_order"),
    "injury_reports": (
        "one linked injury document revision per game",
        "game_id, source_sha256",
    ),
    "coverage": (
        "one assessment per game, measure and provider",
        "game_id, dataset, source",
    ),
    "sources": ("one source revision and locator", "source_sha256, locator"),
    "coverage_summary": (
        "one count per season, stage, dataset, provider and status",
        "season, stage, dataset, source, status",
    ),
    "injury_t60_published": (
        "latest eligible published report per game at T-60",
        "game_id",
    ),
    "injury_t60_system": (
        "latest eligible received report per game at T-60",
        "game_id",
    ),
    "history_events": (
        "one historical provider row; overlaps LiveData",
        "game_id, period, number_event",
    ),
    "history_lineup_seconds": (
        "total seconds per game and pair of lineups",
        "game_id, lineup_home, lineup_away",
    ),
    "lineup_stints": (
        "one consecutive lineup pair per period",
        "game_id, period, stint",
    ),
    "possessions": (
        "one source-flagged completed possession",
        "game_id, period, end_sequence",
    ),
    "field_coverage": (
        "populated and total rows by historical partition and field",
        "partition, field",
    ),
    "lineup_minute_differences": (
        "historical lineup versus box minutes per player-game",
        "game_id, player_id",
    ),
    "possession_differences": (
        "historical possessions versus box estimate per game",
        "game_id",
    ),
}


# These meanings apply across canonical relations; provider extensions retain
# native fields. Join hints describe multiplicity so clients can avoid fanout.
FIELD_NOTES = {
    "game_id": "Canonical game identifier. Preserve leading zeros.",
    "source_sha256": "Digest of the bytes identified by the adapter. Resolve with the source lookup.",
    "game_date": "Eastern game date. A date alone does not establish feature availability.",
    "tip_at": "Scheduled instant recorded by this release. Historical revisions of the tip may exist.",
    "received_at": "Documented local receipt time. Null means unknown.",
    "published_at": "Source issue time. It can precede local receipt.",
    "minutes": "Decimal minutes. Precision and rounding depend on the source.",
    "clock": "Provider-formatted time remaining in the period.",
    "period": "One-based period. Overtime follows regulation.",
    "possession_team": "Source-reported possession team at this action.",
    "source_order": "Original provider sequence within the game.",
    "home_score": "Final home score in games.",
    "away_score": "Final away score in games.",
    "score_home": "Home score at the event.",
    "score_away": "Away score at the event.",
    "x": "Provider-native court coordinate. Confirm origin and units before joining sources.",
    "y": "Provider-native court coordinate. Confirm origin and units before joining sources.",
}


def ident(name):
    return '"' + name.replace('"', '""') + '"'


@dataclass(frozen=True)
class GameScope:
    season: str | None = None
    stage: str | None = None
    game_id: str | None = None
    start: date | None = None
    end: date | None = None

    def __post_init__(self):
        if self.start and self.end and self.end < self.start:
            raise ValueError("End date precedes start date")

    def record(self):
        return {
            k: (v.isoformat() if isinstance(v, date) else v)
            for k, v in asdict(self).items()
            if v is not None
        }

    def games(self):
        predicates, values = [], []
        for field, column, operator in (
            ("season", "season", "="),
            ("stage", "stage", "="),
            ("game_id", "game_id", "="),
            ("start", "game_date", ">="),
            ("end", "game_date", "<="),
        ):
            value = getattr(self, field)
            if value is not None:
                predicates.append(f"{column} {operator} ?")
                values.append(value)
        where = " WHERE " + " AND ".join(predicates) if predicates else ""
        return "SELECT * FROM games" + where, values


@contextmanager
def output_directory(destination):
    destination = Path(destination)
    destination.parent.mkdir(parents=True, exist_ok=True)
    if destination.exists():
        raise FileExistsError(destination)
    with tempfile.TemporaryDirectory(dir=destination.parent) as tmp:
        staged = Path(tmp) / "artifact"
        staged.mkdir()
        yield staged
        if destination.exists():
            raise FileExistsError(destination)
        os.rename(staged, destination)


class Catalog:
    """One read-only catalog handle. CURRENT is resolved once on open."""

    def __init__(self, warehouse, version=None):
        self.warehouse = Path(warehouse)
        self.release_id, self._manifest = frozen(self.warehouse, version)
        folder = self.warehouse / "releases" / self.release_id
        self._storage = catalog_access(
            folder, lambda path: duckdb.connect(str(path), read_only=True)
        )
        self._db = self._storage.__enter__()
        self._db.execute("SET TimeZone='UTC'")
        available = {r[0] for r in self._db.execute("SHOW TABLES").fetchall()}
        self._names = sorted(available & GRAINS.keys())

    def __enter__(self):
        return self

    def close(self):
        self._db.close()
        self._storage.__exit__(None, None, None)

    def __exit__(self, *_):
        self.close()

    def connection(self):
        """Independent DuckDB cursor for a trusted local SQL analysis; use as a context manager."""
        return self._db.cursor()

    def verified_finals(self, season, day):
        """Return official final scores backed by matching verified team box scores."""
        rows = self._db.execute(
            """
            SELECT g.game_id, g.home_id, g.away_id, g.game_date,
                   h.points, a.points, c.source, c.source_sha256
            FROM games g
            JOIN team_game h ON h.game_id=g.game_id AND h.team_id=g.home_id
            JOIN team_game a ON a.game_id=g.game_id AND a.team_id=g.away_id
            JOIN coverage c ON c.game_id=g.game_id AND c.dataset='team_game'
                AND c.status='verified' AND c.source IN ('NBA LiveData','LeagueGameLog')
                AND c.source_sha256=h.source_sha256 AND c.source_sha256=a.source_sha256
            WHERE g.season=? AND g.game_date=? AND h.points=g.home_score AND a.points=g.away_score
            QUALIFY row_number() OVER (PARTITION BY g.game_id ORDER BY c.source)=1
            ORDER BY g.game_id
        """,
            [season, day],
        ).fetchall()
        fields = (
            "game_id",
            "home_id",
            "away_id",
            "game_date",
            "home_score",
            "away_score",
            "source",
            "source_sha256",
        )
        return [dict(zip(fields, row), release_id=self.release_id) for row in rows]

    def datasets(self):
        return list(self._names)

    def describe(self, name):
        if name not in self._names:
            raise KeyError(name)
        fields = self._db.execute("DESCRIBE " + ident(name)).fetchall()
        grain, order = GRAINS[name]
        parts = self._manifest["tables"].get(name)
        return dict(
            api_version=API_VERSION,
            release_id=self.release_id,
            dataset=name,
            grain=grain,
            key=KEYS[name].split(", ") if name in KEYS else [],
            order_by=order.split(", "),
            game_scoped=any(f[0] == "game_id" for f in fields),
            storage="parquet" if parts is not None else "derived",
            rows=sum(p["rows"] for p in parts) if parts is not None else None,
            joins=(
                [
                    {
                        "field": "game_id",
                        "target": "games.game_id",
                        "cardinality": "many-to-one",
                    }
                ]
                if name != "games" and any(f[0] == "game_id" for f in fields)
                else []
            ),
            fields=[
                dict(
                    name=f[0],
                    type=f[1],
                    nullable=f[2] == "YES",
                    description=FIELD_NOTES.get(f[0]),
                )
                for f in fields
            ],
        )

    def partitions(self, name):
        spec = self.describe(name)
        if spec["storage"] != "parquet":
            raise ValueError("Derived relation: export a scan to obtain Parquet")
        return dict(
            api_version=API_VERSION,
            release_id=self.release_id,
            dataset=name,
            files=[
                dict(
                    partition=e["partition"],
                    path=object_path(self.warehouse, e)
                    .relative_to(self.warehouse)
                    .as_posix(),
                    rows=e["rows"],
                    sha256=e["sha256"],
                )
                for e in self._manifest["tables"][name]
            ],
        )

    def source(self, digest):
        if not SHA.fullmatch(digest):
            raise ValueError("Expected a SHA-256 digest")
        rows = self._db.execute(
            "SELECT provider,locator,received_at FROM sources WHERE source_sha256=? ORDER BY locator",
            [digest],
        ).fetchall()
        if not rows:
            raise KeyError(digest)
        return dict(
            release_id=self.release_id,
            source_sha256=digest,
            observations=[
                dict(provider=provider, locator=locator, received_at=received)
                for provider, locator, received in rows
            ],
        )

    def coverage(self, dataset, source, scope=GameScope()):
        games, params = scope.games()
        rows = self._db.execute(
            f"""SELECT coalesce(c.status,'unassessed'),count(*)
            FROM ({games}) g LEFT JOIN coverage c ON g.game_id=c.game_id AND c.dataset=? AND c.source=?
            GROUP BY 1 ORDER BY 1""",
            [*params, dataset, source],
        ).fetchall()
        counts = dict(rows)
        return dict(
            release_id=self.release_id,
            dataset=dataset,
            source=source,
            scope=scope.record(),
            expected=sum(counts.values()),
            applicable_assessed=sum(counts.values())
            - counts.get("unassessed", 0)
            - counts.get("not_applicable", 0),
            counts=counts,
        )

    def scan(self, name, *, columns=None, scope=GameScope()):
        spec = self.describe(name)
        available = [field["name"] for field in spec["fields"]]
        selected = available if columns is None else list(columns)
        if (
            not selected
            or len(set(selected)) != len(selected)
            or set(selected) - set(available)
        ):
            raise ValueError(
                "Projection contains unknown or duplicate fields, or is empty"
            )
        if scope.record() and not spec["game_scoped"]:
            raise ValueError(f"{name} has no game-level scope")
        return Scan(self, name, tuple(selected), scope, tuple(spec["order_by"]))


@dataclass(frozen=True)
class Scan:
    catalog: Catalog
    dataset: str
    columns: tuple
    scope: GameScope
    _order: tuple

    def _query(self, ordered=False):
        selected = ",".join("d." + ident(c) for c in self.columns)
        sql = f"SELECT {selected} FROM {ident(self.dataset)} d"
        params = []
        if self.scope.record():
            games, params = self.scope.games()
            sql += f" SEMI JOIN ({games}) g ON d.game_id=g.game_id"
        if ordered:
            sql += " ORDER BY " + ",".join("d." + ident(c) for c in self._order)
        return sql, params

    def preview(self, limit=20):
        if not 1 <= limit <= 100:
            raise ValueError("Preview limit must be between 1 and 100")
        sql, params = self._query(True)
        rows = self.catalog._db.execute(sql + " LIMIT ?", [*params, limit]).fetchall()
        return [
            {
                k: None if isinstance(v, float) and not isfinite(v) else v
                for k, v in zip(self.columns, row, strict=True)
            }
            for row in rows
        ]

    @contextmanager
    def batches(self, batch_size=65536):
        """Yield an Arrow RecordBatchReader. Install the arrow extra."""
        if batch_size < 1:
            raise ValueError("Batch size must be positive")
        with self.catalog.connection() as cursor:
            sql, params = self._query()
            reader = cursor.execute(sql, params).fetch_record_batch(batch_size)
            try:
                yield reader
            finally:
                reader.close()

    def export(self, destination):
        sql, params = self._query(True)
        with output_directory(destination) as out:
            path = out / "data.parquet"
            self.catalog._db.execute(
                f"COPY ({sql}) TO {literal(path)} (FORMAT PARQUET, COMPRESSION ZSTD)",
                params,
            )
            count = self.catalog._db.execute(
                "SELECT count(*) FROM read_parquet(?)", [str(path)]
            ).fetchone()[0]
            receipt = dict(
                api_version=API_VERSION,
                release_id=self.catalog.release_id,
                dataset=self.dataset,
                columns=list(self.columns),
                scope=self.scope.record(),
                rows=count,
                sha256=checksum(path),
            )
            (out / "receipt.json").write_text(json.dumps(receipt, indent=2) + "\n")
        return receipt
