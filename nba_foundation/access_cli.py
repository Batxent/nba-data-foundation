"""CLI adapters for the release-pinned SDK."""

import json
from datetime import date
from pathlib import Path

from .catalog import Catalog, GameScope
from .ingest import input_contract
from .schema import TABLES
from .training import export_home_win


def register(commands):
    p = commands.add_parser("contract", help="emit canonical producer JSON Schema")
    p.add_argument("dataset", choices=TABLES)
    p.set_defaults(access=True)
    for name in (
        "catalog",
        "describe",
        "partitions",
        "preview",
        "export",
        "coverage",
        "source",
        "training-set",
        "serve",
    ):
        p = commands.add_parser(name)
        p.set_defaults(access=True)
        p.add_argument("warehouse", type=Path)
        p.add_argument(
            "--version",
            help="immutable release digest; resolves CURRENT once by default",
        )
        if name in ("describe", "partitions", "preview", "export", "coverage"):
            p.add_argument("dataset")
        if name in ("preview", "export", "coverage", "training-set"):
            p.add_argument("--season")
            p.add_argument("--stage")
            p.add_argument("--game-id")
            p.add_argument(
                "--start", type=date.fromisoformat, help="inclusive Eastern game date"
            )
            p.add_argument(
                "--end", type=date.fromisoformat, help="inclusive Eastern game date"
            )
        if name in ("preview", "export"):
            p.add_argument(
                "--field", action="append", help="project a column; repeat for more"
            )
        if name == "preview":
            p.add_argument("--limit", type=int, default=20)
        if name == "coverage":
            p.add_argument("--source", required=True)
        if name == "source":
            p.add_argument("sha256")
        if name in ("export", "training-set"):
            p.add_argument("destination", type=Path)
        if name == "training-set":
            p.add_argument("--train-end", required=True, type=date.fromisoformat)
            p.add_argument("--validation-end", required=True, type=date.fromisoformat)
            p.add_argument(
                "--availability", choices=("system", "retrospective"), default="system"
            )
            p.add_argument("--lead-minutes", type=int, default=60)
        if name == "serve":
            p.add_argument("--port", type=int, default=8765)


def run(args):
    command = args.command
    if command == "contract":
        result = input_contract(args.dataset)
    elif command == "serve":
        try:
            import uvicorn
            from .api import create_app
        except ModuleNotFoundError as e:
            raise SystemExit('Install the api extra: pip install ".[api]"') from e
        uvicorn.run(
            create_app(args.warehouse, args.version), host="127.0.0.1", port=args.port
        )
        return
    else:
        scope = GameScope(
            **{
                k: getattr(args, k, None)
                for k in ("season", "stage", "game_id", "start", "end")
            }
        )
        with Catalog(args.warehouse, args.version) as cat:
            if command == "catalog":
                result = dict(release_id=cat.release_id, datasets=cat.datasets())
            elif command == "describe":
                result = cat.describe(args.dataset)
            elif command == "partitions":
                result = cat.partitions(args.dataset)
            elif command == "source":
                result = cat.source(args.sha256)
            elif command == "coverage":
                result = cat.coverage(args.dataset, args.source, scope)
            elif command == "training-set":
                result = export_home_win(
                    cat,
                    args.destination,
                    scope,
                    train_end=args.train_end,
                    validation_end=args.validation_end,
                    availability=args.availability,
                    lead_minutes=args.lead_minutes,
                )
            else:
                scan = cat.scan(args.dataset, columns=args.field, scope=scope)
                result = (
                    dict(release_id=cat.release_id, rows=scan.preview(args.limit))
                    if command == "preview"
                    else scan.export(args.destination)
                )
    print(json.dumps(result, default=str, indent=2, allow_nan=False))
