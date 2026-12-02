"""Lossless block storage for historical DuckDB catalogs."""

import hashlib
import json
import os
import re
import tempfile
import zlib
from contextlib import contextmanager
from pathlib import Path

import duckdb
from filelock import FileLock

BLOCK = 1024 * 1024
DIGEST = re.compile(r"[0-9a-f]{64}")
INDEX = "catalog.blocks.json"


def blocks(folder):
    index = json.loads((folder / INDEX).read_bytes())
    if index.get("format") != 1:
        raise ValueError("Unsupported packed catalog format")
    for sha in index["blocks"]:
        if not DIGEST.fullmatch(sha):
            raise ValueError("Invalid catalog block digest")
        packed = (folder.parents[1] / "catalog-blocks" / sha).read_bytes()
        try:
            raw = zlib.decompress(packed)
        except zlib.error as exc:
            raise ValueError(f"Corrupt catalog block {sha}") from exc
        if not 0 < len(raw) <= BLOCK or hashlib.sha256(raw).hexdigest() != sha:
            raise ValueError(f"Corrupt catalog block {sha}")
        yield raw


def unpack(folder, output=None):
    digest = hashlib.sha256()
    for data in blocks(folder):
        digest.update(data)
        if output is not None:
            output.write(data)
    if digest.hexdigest() != (folder / "catalog.sha256").read_text().strip():
        raise ValueError("Packed catalog checksum mismatch")


@contextmanager
def catalog_access(folder, opener):
    """Open hot files directly; keep temporary cold files alive for the caller."""
    path = folder / "catalog.duckdb"
    try:
        result = opener(path)
    except (FileNotFoundError, duckdb.IOException):
        if path.exists() or not (folder / INDEX).exists():
            raise
    else:
        yield result
        return
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "catalog.duckdb"
        with path.open("xb") as output:
            unpack(folder, output)
        yield opener(path)


def durable_write(path, data):
    with path.open("xb") as stream:
        stream.write(data)
        stream.flush()
        os.fsync(stream.fileno())


def sync_directory(path):
    if os.name == "posix":
        fd = os.open(path, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def pack(folder, store):
    database = folder / "catalog.duckdb"
    index = []
    written = 0
    store.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(dir=folder) as tmp, database.open("rb") as stream:
        tmp = Path(tmp)
        while data := stream.read(BLOCK):
            sha = hashlib.sha256(data).hexdigest()
            index.append(sha)
            target = store / sha
            if not target.exists():
                compressed = zlib.compress(data, level=3)
                staged = tmp / "block"
                durable_write(staged, compressed)
                os.replace(staged, target)
                written += len(compressed)
        staged = tmp / INDEX
        metadata = json.dumps(dict(format=1, blocks=index)).encode()
        durable_write(staged, metadata)
        sync_directory(store)
        sync_directory(store.parent)
        os.replace(staged, folder / INDEX)
        sync_directory(folder)
        # Independently verify stored bytes before evicting the hot copy.
        unpack(folder)
        size = database.stat().st_size
        database.unlink()
        sync_directory(folder)
    return size, written


def compact(warehouse, keep=1):
    """Keep CURRENT and the newest other manifests, up to keep hot releases."""
    from .release import frozen, verify

    if keep < 1:
        raise ValueError("keep must be at least one")
    warehouse = Path(warehouse)
    removed = stored = 0
    versions = []
    with FileLock(warehouse / ".publish.lock"):
        current, _ = frozen(warehouse)
        releases = sorted(
            (
                p
                for p in (warehouse / "releases").iterdir()
                if p.name != current and DIGEST.fullmatch(p.name)
            ),
            key=lambda p: ((p / "manifest.json").stat().st_mtime_ns, p.name),
            reverse=True,
        )
        for folder in releases[keep - 1 :]:
            if (folder / "catalog.duckdb").is_file():
                verify(warehouse, folder.name)
                size, growth = pack(folder, warehouse / "catalog-blocks")
                removed += size
                stored += growth
                versions.append(folder.name)
    return dict(
        compacted=versions, hot_catalog_bytes_removed=removed, new_block_bytes=stored
    )
