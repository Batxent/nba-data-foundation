"""Summarize partition revisions and coverage transitions between pinned releases."""

from contextlib import ExitStack

import duckdb
from .storage import catalog_access

from .release import frozen, literal, verify


def changes(warehouse, old, new=None):
    old, a = frozen(warehouse, old)
    new, b = frozen(warehouse, new)

    def entries(m):
        return {
            (name, p["partition"]): p["sha256"]
            for name, parts in m["tables"].items()
            for p in parts
        }

    left, right = entries(a), entries(b)
    partitions = [
        {"table": t, "partition": p, "old": left.get((t, p)), "new": right.get((t, p))}
        for t, p in sorted(left.keys() | right.keys())
        if left.get((t, p)) != right.get((t, p))
    ]
    with ExitStack() as storage, duckdb.connect() as db:
        for version, alias in ((old, "previous"), (new, "current_release")):
            verify(warehouse, version)
            folder = warehouse / "releases" / version
            storage.enter_context(
                catalog_access(
                    folder,
                    lambda path: db.execute(
                        f"ATTACH {literal(path)} AS {alias} (READ_ONLY)"
                    ),
                )
            )
        rows = db.sql("""SELECT dataset,source,a.status AS old_status,b.status AS new_status,count(*) AS games
            FROM previous.coverage a FULL JOIN current_release.coverage b USING(game_id,dataset,source)
            WHERE (a.status,a.reason) IS DISTINCT FROM (b.status,b.reason)
            GROUP BY ALL ORDER BY ALL""").fetchall()
    return dict(
        old=old,
        new=new,
        partitions=partitions,
        coverage=[
            dict(
                zip(
                    ("dataset", "source", "old_status", "new_status", "games"),
                    row,
                    strict=True,
                )
            )
            for row in rows
        ],
    )
