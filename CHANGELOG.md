# Release notes

## 0.5.0

Compact historical DuckDB catalogs into shared compressed blocks. Use `update --keep-hot N` or `compact --keep N`. Pinned queries, comparison, verification and restore support packed releases. Restoring a packed catalog reproduces the original database bytes.

## 0.4.0

Updates publish daily coverage, repair incomplete games and refresh official corrections. Raw source caching records URL, receipt time and digest. Compatible warehouses update their catalog incrementally. Use `Catalog.verified_finals(season, day)` for release-pinned official scores.

## 0.3.0

Run `nba-foundation update warehouse` to append newly completed regular-season and playoff games from the current NBA schedule. The command downloads and validates NBA play-by-play and box scores before publishing a local release. Use `--since YYYY-MM-DD` to backfill missing games by Eastern game date. Existing game IDs are skipped, including games with later corrections.

## 0.2.0

Adds producer JSON Schemas and a reusable partition writer, a release-pinned Python catalog, bounded previews, coverage against expected games, source lookup, streaming Arrow batches, distributed file plans, scoped Parquet exports, a point-in-time home-win training recipe, and optional HTTP/OpenAPI access. Storage format 1 is unchanged. See [the interface guide](docs/architecture.md).

## 0.1.0

Initial local catalog format. Includes immutable season partitions, DuckDB reconstruction, game-level coverage, report-time queries, an offline NBA LiveData adapter, optional historical possession/lineup diagnostics and synthetic release tests. The GitHub release includes a reproducible synthetic warehouse. Real NBA data stays with its provider or the operator's authorized storage.
