# NBA Data Foundation

Build a versioned basketball research catalog on your own machine. Each release includes a portable DuckDB database, immutable Parquet partitions, source references and game-level coverage. A researcher can pin the release ID, inspect exclusions and rebuild the database after moving the warehouse.

## Use as a Python dependency

From a Python 3.11+ project managed by uv, run:

```sh
uv add "nba-data-foundation @ git+https://github.com/Batxent/nba-data-foundation.git@v0.5.0"
```

Commit `pyproject.toml` and `uv.lock`. Other contributors can then run `uv sync` to install the same environment.

For a pip project, add this line to `requirements.txt` and run `python -m pip install -r requirements.txt` in the project environment:

```text
nba-data-foundation @ git+https://github.com/Batxent/nba-data-foundation.git@v0.5.0
```

To fetch new games, run `uv run nba-foundation update ./warehouse` (or `nba-foundation update ./warehouse` in an activated environment). Once the command reports a release, open it from a script or notebook using that same environment and warehouse path:

```python
from nba_foundation import Catalog

catalog = Catalog("./warehouse")
```

The Git tag pins the software version. Record the data release ID returned by `update` to reproduce a particular analysis.

## Choose an interface

| Task | Entry point |
|---|---|
| Add a source | `nba-foundation contract games` and the streaming `nba_foundation.ingest.Partition` writer |
| Audit a cohort | `Catalog.coverage(dataset, source, GameScope(...))` includes unassessed games in the denominator |
| Analyze a season | Project and filter with `Catalog.scan`, read Arrow batches, or export a checksummed subset |
| Scan in Spark or Arrow Dataset | `nba-foundation partitions warehouse events` returns the exact immutable Parquet file list |
| Build a training set | `nba-foundation training-set` exports decision-time features, labels, chronological splits and a recipe receipt |
| Connect an application or AI tool | Install `.[api]`, run `nba-foundation serve warehouse`, then open `http://127.0.0.1:8765/docs` or `/openapi.json` |

Read the [architecture and interface guide](docs/architecture.md) for executable examples, timing assumptions and the distributed deployment design. Install `.[arrow]` for streaming Arrow record batches. The core package reads and writes Parquet through DuckDB.

## Use with Codex

Open this checkout in Codex to use the bundled [nba-data-foundation skill](.agents/skills/nba-data-foundation/SKILL.md). To use it in another project, ask Codex:

> Use $skill-installer to install the skill from https://github.com/Batxent/nba-data-foundation/tree/main/.agents/skills/nba-data-foundation

Restart Codex after installing. Try “Use $nba-data-foundation to update my warehouse and show which games were added” or “Check play-by-play coverage for this game in my local warehouse.”

## Update a local warehouse

Run `nba-foundation update warehouse` for current-season regular-season and playoff games. Times are US Eastern. On first use the window begins yesterday. Later runs catch up from the most recent warehouse game date and retry known incomplete games in the upstream schedule. Use inclusive `--since` and `--through` to select a window:

```sh
nba-foundation update warehouse --since 2026-12-01 --through 2026-12-01
```

For each day, `expected` lists scheduled finals, `verified` lists games with verified events and both box-score datasets, `pending` gives the missing or rejected datasets and reasons, and `not_final` lists scheduled games still awaiting a final. Verified datasets from other providers remain available. A feed failure can publish partial coverage; a schedule or publication failure leaves the prior release active. Inspect `pending` even on a successful command. Rerun to repair gaps. Use `--refresh` to check already verified LiveData for corrections in the window. Failed refreshes preserve previous verified facts and are reported under `refresh_errors`. Conflicts with verified scores from another provider require reconciliation.

The updater records feed URLs, receipt times, SHA-256 digests and the adapter version. Raw bodies are deduplicated under `warehouse/raw/<sha256>`. Use `--raw-cache DIR` to store them under `DIR/nba-source-bodies-v1`, `--raw-retention-days N` to expire bodies unused for N days, or `--no-raw-cache` to retain only catalog provenance. Expiring a body removes local replay of its original bytes; pinned data releases remain readable.

Preparation runs outside the publish lock. If a different writer publishes during preparation, rerun against the new release. Compatible releases update the affected catalog rows and reuse immutable Parquet; an older ruleset triggers a full catalog rebuild once. Each release still exposes a standalone database. The result includes preparation, publication, catalog and full verification timings. For models, `Catalog.verified_finals(season, day)` returns official scores with team identities, provider, source digest and release ID.

## Limit historical catalog storage

Use `nba-foundation update warehouse --keep-hot 2` for routine updates. To compact an existing warehouse without fetching games:

```sh
nba-foundation compact warehouse --keep 2
```

This retains CURRENT and skips the newest other release by manifest timestamp. Older standalone catalog files are split into shared compressed 1 MiB blocks, read back and checked against the original SHA-256 before their hot copies are removed. Omitting storage options preserves the existing layout. Repeating compaction is safe. The reported byte counts describe logical catalog bytes removed and new compressed block payloads. Physical savings depend on filesystem sharing.

Use `with Catalog(warehouse, version) as catalog:` for pinned research. Opening a packed catalog temporarily materializes one database in the system temporary directory for the lifetime of the handle. Allow space for its uncompressed size. For an external SQL tool, use `nba-foundation restore warehouse /path/to/copy.duckdb --version ID`. The current release remains directly accessible. Back up or move `catalog-blocks/` together with `objects/`, `releases/` and `CURRENT`. Parquet, raw-cache retention and independent data revisions keep their existing lifetimes.

## Try it with fictional games

Python 3.11+ and a local filesystem with hard-link support are required.

```sh
python -m venv .venv
. .venv/bin/activate
pip install .
nba-foundation demo sample
nba-foundation build sample warehouse
nba-foundation verify warehouse
nba-foundation restore warehouse restored.duckdb
python -c "import duckdb; print(duckdb.connect('restored.duckdb', read_only=True).sql('FROM coverage_summary'))"
```

The example has two scheduled games, one event feed and one injury report. The report was published before tip-off and collected the following day. Query `injury_t60_published` and `injury_t60_system` to see which historical questions it can answer.

For a working supervised-learning example, generate eight fictional two-game slates:

```sh
nba-foundation demo ml-inputs --training
nba-foundation build ml-inputs ml-warehouse
nba-foundation training-set ml-warehouse training --train-end 2020-01-05 --validation-end 2020-01-07
```

Open `training/recipe.json` for the feature list and input release. `training/fit_train.parquet` contains the eight eligible training examples. The release assets also include the synthetic training bundle, the OpenAPI specification and input contracts.

## Import NBA LiveData locally

Supply a ScheduleLeagueV2 response, plus uncompressed LiveData files in one directory named `playbyplay_GAMEID.json` and `boxscore_GAMEID.json`. Use a frozen schedule with the intended date coverage. The converter reads completed regular-season and playoff games in that snapshot. Play-in, cup finals and exhibitions have distinct stage identifiers and are outside this adapter. Each expected game gets a coverage record even if its feeds are absent. Event and box facts from this adapter are admitted together after checking game identity, all periods, the final score and player scoring totals.

```sh
nba-foundation convert-nba schedule.json feeds inputs
nba-foundation build inputs warehouse
```

Other adapters can write the same [table contract](SCHEMA.md). Supply data you are entitled to process. This repository distributes software and fictional fixtures. Upstream data, marks, images and feeds retain their own terms. See [NBA terms](https://www.nba.com/termsofuse).

## Query and reproduce a release

Read `warehouse/CURRENT` to get its 64-character release ID. For a hot release, open `warehouse/releases/<id>/catalog.duckdb` with any compatible DuckDB client. The database is self-contained and opens read-only without the source archive.

```sql
SELECT season, stage, dataset, status, games FROM coverage_summary ORDER BY ALL;
SELECT game_id, source, reason FROM coverage WHERE status = 'rejected';
SELECT * FROM events WHERE game_id = 'demo-1' ORDER BY source_order;
```

`build` processes the complete inventory supplied for that release. It reuses unchanged partitions and rebuilds the query database; a one-game correction currently rewrites its input partition and the database. Validation runs before the current pointer switches. Existing release IDs remain available. Concurrent builds of different snapshots publish in completion order; pin an ID when repeatability matters.

`verify` checks the manifest, Parquet object bytes and the local catalog checksum. These hashes detect changes and corruption; they provide no external publisher authentication. `restore --version ID` builds a **new** database from the verified Parquet files. Use the same tagged builder and pinned DuckDB version. Byte layout of a rebuilt DuckDB file can vary while query results remain identical. Copy `objects/`, `catalog-blocks/` if present, the selected release directory and optionally `CURRENT` to transport a release. Keep private warehouses separate from public artifacts.

```sh
nba-foundation diff warehouse OLD_RELEASE NEW_RELEASE
nba-foundation restore warehouse another.duckdb --version OLD_RELEASE
python -m unittest discover -s tests -v
```

## Contribute

Report data issues with the dataset, game ID, source revision, expected result and a minimal shareable example. For a parser change, add a fictional regression fixture and document how coverage or derived results change. Keep source order and source identifiers intact. An incompatible contract or transformation change requires a documented release and its own reproducible builder. See the [schema](SCHEMA.md) and [release notes](CHANGELOG.md). Code and the fictional examples are licensed under Apache-2.0.
