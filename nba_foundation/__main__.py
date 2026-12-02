import argparse
import json
from pathlib import Path

from . import build, restore, verify
from .changes import changes
from .demo import demo
from .livedata import convert


def main():
    parser = argparse.ArgumentParser(
        description="Build and verify a local basketball data release"
    )
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("demo").add_argument("inputs", type=Path)
    p = commands.add_parser("convert-nba")
    for arg in ("schedule", "feeds", "inputs"):
        p.add_argument(arg, type=Path)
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
    args = parser.parse_args()
    if args.command == "demo":
        demo(args.inputs)
    elif args.command == "convert-nba":
        convert(args.schedule, args.feeds, args.inputs)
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
