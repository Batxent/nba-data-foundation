---
name: nba-data-foundation
description: Add NBA Data Foundation to a Python project, update a local NBA Data Foundation warehouse, check game-level coverage, and query or export release-pinned play-by-play and box scores.
---

# NBA Data Foundation

Use the warehouse path supplied by the user or already used by their project. For a new warehouse, the examples use `warehouse` relative to the project. For read-only questions, open the existing release.

## Add the project dependency

For a project integration request, inspect the project's existing dependency configuration and use its package manager. The library requires Python 3.11+. For uv, run this from the consuming project:

```sh
uv add "nba-data-foundation @ git+https://github.com/Batxent/nba-data-foundation.git@v0.5.0"
```

Keep the resulting project manifest and lockfile together. For a pip requirements workflow, add `nba-data-foundation @ git+https://github.com/Batxent/nba-data-foundation.git@v0.5.0` to the project's requirements file and install it with `python -m pip install -r requirements.txt` (adjust the filename as needed). Preserve an existing compatible pin unless the user requests an upgrade. To verify the installation, run `python -c "from nba_foundation import Catalog"` in the project environment. Prefix Python and CLI commands with `uv run` in uv projects.

A request to add the dependency only needs a working install. When the user also wants data, update the warehouse and open the resulting release with `Catalog("./warehouse")` from the same project directory.

## Bring in new games

Run `nba-foundation update warehouse` when the user requests fresh data. It fetches final regular-season and playoff games directly from the NBA CDN. Interpret “yesterday” by the US Eastern game date. For a requested backfill, pass `--since YYYY-MM-DD` (inclusive, within the upstream schedule's season). Use the same date for `--since` and `--through` to audit one day. Retry missing coverage with the same command. Use `--refresh` for upstream corrections.

Report the pinned `release`, and for each day compare the length of `verified` to `expected`. Show pending game IDs and their dataset reasons, scheduled games still awaiting a final, and any refresh errors. An empty `added_games` can accompany completed repairs or outstanding gaps. In a running notebook reopen the Catalog to see a newly published release.

## Manage historical catalog space

When requested, use `nba-foundation compact warehouse --keep N` to retain CURRENT and protect up to N hot catalogs. Use `update --keep-hot N` for recurring updates with compaction. Report logical bytes removed and stored. Read old releases with a context-managed Catalog or restore a standalone file for an external SQL tool. Include `catalog-blocks/` in backups and allow temporary space for cold queries.

## Answer a research question

Use the requested release ID, or read `warehouse/CURRENT` once and use that ID across the analysis. Keep game IDs as strings, including leading zeros. Substitute the actual warehouse, release ID and game ID below.

```sh
nba-foundation coverage warehouse events --source "NBA LiveData" --game-id GAME_ID --version RELEASE_ID
nba-foundation preview warehouse events --game-id GAME_ID --version RELEASE_ID
```

Inspect the coverage status before interpreting an empty result. For team or player box scores use `team_game` or `player_game`. For full event sequences, query via a pinned Catalog connection and order by `source_order` within each game. For a reusable subset, use `nba-foundation export --help` and pin the same release. Include the release ID and relevant gaps when reporting research results.

For older seasons, consult the [offline import workflow](https://github.com/Batxent/nba-data-foundation/blob/v0.5.0/README.md#import-nba-livedata-locally). An offline build takes a complete inventory, so building a single-game input into an existing warehouse can remove other games from the new current release.
