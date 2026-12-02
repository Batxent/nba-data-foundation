"""Canonical source-adapter contract and streaming partition writer."""

import gzip
import json
import re
from contextlib import ExitStack
from datetime import date, datetime
from functools import lru_cache
from math import isfinite
from pathlib import Path

from .schema import TABLES, KEYS


@lru_cache(maxsize=None)
def _columns(table):
    if table not in TABLES:
        raise ValueError(f"Unknown input table: {table}")
    return dict(column.split() for column in TABLES[table].split(", "))


def _required(table):
    extra = {
        "games": ("season", "stage", "game_date", "home_id", "away_id"),
        "coverage": ("status",),
    }
    return (*KEYS[table].split(", "), *extra.get(table, ()))


def input_contract(table):
    types = {
        "VARCHAR": "string",
        "DATE": "string",
        "TIMESTAMPTZ": "string",
        "INTEGER": "integer",
        "DOUBLE": "number",
    }
    required = _required(table) if table in TABLES else ()
    properties = {}
    for name, kind in _columns(table).items():
        typ = types[kind]
        field = {"type": typ if name in required else [typ, "null"]}
        if kind in ("DATE", "TIMESTAMPTZ"):
            field["format"] = "date" if kind == "DATE" else "date-time"
        if name == "source_sha256":
            field["pattern"] = "^[0-9a-f]{64}$"
        if table == "coverage" and name == "status":
            field["enum"] = ["verified", "missing", "rejected", "not_applicable"]
        properties[name] = field
    result = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "title": table,
        "type": "object",
        "properties": properties,
        "required": list(required),
        "additionalProperties": False,
    }
    if table == "coverage":
        result["allOf"] = [
            {
                "if": {
                    "properties": {
                        "status": {"enum": ["missing", "rejected", "not_applicable"]}
                    }
                },
                "then": {
                    "required": ["reason"],
                    "properties": {"reason": {"type": "string", "minLength": 1}},
                },
            }
        ]
    return result


def normalized(table, row):
    columns = _columns(table)
    if row.keys() - columns.keys() or any(row.get(k) is None for k in _required(table)):
        raise ValueError(f"Unknown fields or missing required values in {table}")
    result = {}
    for field, value in row.items():
        kind = columns[field]
        if value is not None:
            if (
                kind == "VARCHAR"
                and isinstance(value, int)
                and not isinstance(value, bool)
            ):
                value = str(value)
            if (
                kind == "INTEGER"
                and isinstance(value, str)
                and re.fullmatch(r"[+-]?[0-9]+", value)
            ):
                value = int(value)
            if kind == "INTEGER" and type(value) is not int:
                raise ValueError(f"Expected integer for {field}")
            if kind == "DOUBLE" and (
                type(value) not in (int, float) or not isfinite(value)
            ):
                raise ValueError(f"Expected finite number for {field}")
            if kind in ("VARCHAR", "DATE", "TIMESTAMPTZ") and not isinstance(
                value, str
            ):
                raise ValueError(f"Expected string for {field}")
            if kind == "DATE":
                date.fromisoformat(value)
            if (
                kind == "TIMESTAMPTZ"
                and datetime.fromisoformat(value).utcoffset() is None
            ):
                raise ValueError(f"Expected timezone offset for {field}")
            if field == "source_sha256" and not re.fullmatch("[0-9a-f]{64}", value):
                raise ValueError("Invalid source digest")
        result[field] = value
    if table == "coverage" and (
        row["status"] not in ("verified", "missing", "rejected", "not_applicable")
        or (row["status"] != "verified" and not row.get("reason"))
    ):
        raise ValueError("Invalid coverage status or missing reason")
    return result


class Partition:
    """Write one bounded partition per table without retaining a season in RAM."""

    def __init__(self, path, name):
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", name):
            raise ValueError("Expected a single partition name")
        self.path, self.name = Path(path), name
        self.stack = ExitStack()
        self.files = {}
        self.sources = set()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return self.stack.__exit__(*exc)

    def put(self, table, row):
        row = normalized(table, row)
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
