import argparse
import json
from pathlib import Path
from datetime import date
from .update import update, CDN, DownloadError

from .storage import compact
from . import access_cli
from . import build, restore, verify
from .changes import changes
from .demo import demo, demo_training
from .livedata import convert


def main():
    parser = argparse.ArgumentParser(
        description="Build and verify a local basketball data release"
    )
    commands = parser.add_subparsers(dest="command", required=True)
    p = commands.add_parser("demo")
    p.add_argument("inputs", type=Path)
    p.add_argument(
        "--training",
        action="store_true",
        help="generate eight fictional slates for chronological ML splits",
    )
    p = commands.add_parser("convert-nba")
    for arg in ("schedule", "feeds", "inputs"):
        p.add_argument(arg, type=Path)
    p = commands.add_parser("update", help="fetch newly completed NBA games")
    p.add_argument("warehouse", type=Path)
    p.add_argument(
        "--since", type=date.fromisoformat, help="first Eastern game date (inclusive)"
    )
    p.add_argument(
        "--base-url", default=CDN, help="NBA static/json root or compatible mirror"
    )
    p.add_argument(
        "--refresh",
        action="store_true",
        help="recheck verified LiveData in the selected window",
    )
    p.add_argument(
        "--through", type=date.fromisoformat, help="last Eastern game date (inclusive)"
    )
    p.add_argument(
        "--raw-retention-days",
        type=int,
        help="expire cached bodies unused for this many days",
    )
    p.add_argument(
        "--keep-hot", type=int, help="compact older catalogs after a successful update"
    )
    cache = p.add_mutually_exclusive_group()
    cache.add_argument(
        "--raw-cache", type=Path, help="directory for content-addressed source bodies"
    )
    cache.add_argument("--no-raw-cache", action="store_true")
    p = commands.add_parser(
        "compact", help="deduplicate older catalog files; keep CURRENT hot"
    )
    p.add_argument("warehouse", type=Path)
    p.add_argument("--keep", type=int, default=1)
    p = commands.add_parser("build")
    p.add_argument("inputs", type=Path)
    p.add_argument("warehouse", type=Path)
    for name in ("verify", "restore"):
        p = commands.add_parser(name)
        p.add_argument("warehouse", type=Path)
        p.add_argument("--version", help="release digest (defaults to CURRENT)")
        if name == "restore":
            p.add_argument("database", type=Path)
    p = commands.add_parser("diff")
    p.add_argument("warehouse", type=Path)
    p.add_argument("old")
    p.add_argument("new", nargs="?")
    access_cli.register(commands)
    args = parser.parse_args()
    if getattr(args, "access", False):
        try:
            return access_cli.run(args)
        except (ValueError, KeyError, OSError) as exc:
            parser.exit(1, f"{exc}\n")
    if args.command == "demo":
        (demo_training if args.training else demo)(args.inputs)
    elif args.command == "convert-nba":
        convert(args.schedule, args.feeds, args.inputs)
    elif args.command == "update":
        if args.keep_hot is not None and args.keep_hot < 1:
            parser.error("--keep-hot must be at least one")
        try:
            result = update(
                args.warehouse,
                args.since,
                args.base_url,
                refresh=args.refresh,
                through=args.through,
                raw_retention_days=args.raw_retention_days,
                raw_cache=args.raw_cache,
                cache_raw=not args.no_raw_cache,
            )
        except (OSError, ValueError, KeyError, RuntimeError, DownloadError) as exc:
            parser.exit(1, f"Update failed: {exc}\n")
        if args.keep_hot is not None and result["release"]:
            try:
                result["storage"] = compact(args.warehouse, args.keep_hot)
            except (OSError, ValueError) as exc:
                print(json.dumps(result, indent=2))
                parser.exit(1, f"Update succeeded but compaction failed: {exc}\n")
        print(json.dumps(result, indent=2))
    elif args.command == "compact":
        print(json.dumps(compact(args.warehouse, args.keep), indent=2))
    elif args.command == "build":
        print(build(args.inputs, args.warehouse))
    elif args.command == "diff":
        print(json.dumps(changes(args.warehouse, args.old, args.new), indent=2))
    elif args.command == "verify":
        print(verify(args.warehouse, args.version))
    else:
        print(restore(args.warehouse, args.version, args.database))


if __name__ == "__main__":
    main()
