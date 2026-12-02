# Architecture and public interfaces

The unit of exchange is a **release**. A producer constructs one from a declared inventory, a researcher cites its digest, a distributed worker reads its Parquet objects, and a model artifact records it alongside its feature recipe. Every interface that resolves CURRENT pins that digest for its lifetime. Software version, storage format, release digest, read API version and feature recipe version have independent meanings.

## Components and ownership

| Responsibility | Code or artifact | Contract |
|---|---|---|
| Source acquisition | Provider/operator; offline LiveData adapter in `livedata.py` | Preserve permitted raw bytes, provider IDs, acquisition timestamps, units and revision history. The caller supplies the authorized inventory. |
| Canonical input | `ingest.Partition`, `input_contract(table)`, `schema.py` | Produce typed NDJSON by game, team, player, action and document revision. A source may also contribute a supported, pinned historical Parquet partition. |
| Reconciliation | Provider adapter and `release.build` | Match final identity, teams, periods and scores. Record dataset-specific verified, rejected, missing and inapplicable cases against expected games. The canonical builder checks keys, references and applicable event/coverage invariants. |
| Storage and publication | Parquet objects, release manifest, DuckDB catalog and CURRENT | An object digest identifies its bytes. Validate a staged catalog before switching CURRENT. Rebuild derived relations with the release's transformation rules. |
| Research access | `Catalog`, `GameScope`, SQL and Arrow readers | Discover actual relations, grain, key, types and units. Project fields, apply scope, inspect coverage and export reproducible subsets. |
| Training data | `training.export_home_win` | A versioned recipe consumes one catalog, aligns labels by game, enforces decision-time eligibility and chronological splits, and emits hashed artifacts. |
| Application and AI access | `api.create_app` and OpenAPI | Structured read operations with bounded previews, release ID, field discovery, coverage and source lookup. The server pins one release on startup. |

Raw and normalized identifiers serve different joins. Keep leading zeros in NBA IDs, preserve ESPN game IDs when available, and retain source sequence for simultaneous events. Lineups, possessions and field-availability diagnostics are versioned derived relations. A game appearing in LiveData and a historical source has two event representations. Datasets and source identifiers must be selected explicitly when counting observations.

## Basketball data domains

| Domain | Available interfaces | Next modeling requirement |
|---|---|---|
| Identity and schedule | Game ID, season, stage, Eastern date, designated sides, optional scheduled tip and ESPN mapping | Effective-dated franchise/team/player aliases and roster stints; distinguish scheduled, played, postponed and canceled fixtures. |
| Outcome and participation | Team and player final lines, minutes, scores, referenced source digest | Separate box revisions and time-known snapshots; standardize minutes and DNP reasons by provider. |
| In-game actions and spatial data | Ordered actions, period, score, provider-native coordinates, possessions, lineup stints | Court dimensions, coordinate orientation and shot units per source; multi-object tracking needs a separate time/frame grain and calibration. |
| Availability and context | Injury-document revisions and configurable training cutoffs | Player-level status extraction and evidence, report omissions, schedule revisions, news rights and observed-time tracking. |
| Tracking and derived measures | Source-specific coverage, optional historical field-availability matrix and reconciliation reports | Release-specific metric definitions and applicability by era. Per-game tracking totals, shot-level pressure and frame trajectories require different keys. |
| Research products | Versioned samples, exclusions, source evidence, decisions, features, labels and splits | Entity-level, sequence and multimodal tasks with explicit sampling units, feature lineage and validation criteria. |

## Source adapter development

Run `nba-foundation contract games` to obtain the canonical JSON Schema. One adapter owns retrieval, decoding and reconciliation for its source; the release builder owns publication. `Partition` streams compressed rows and validates field names, keys, canonical primitive types, source digests and coverage states as it writes. Raw input from other implementations can use the same schema; cross-row validation happens during build. Existing input files and read APIs retain storage format 1.

```python
from nba_foundation.ingest import Partition

# game is the normalized, expected fixture; sha identifies the captured source.
with Partition(inputs, "2025-26-regular") as part:
    part.source(sha, provider, source_locator, received_at)
    part.put("games", {**game, "source_sha256": sha})
    part.coverage(game["game_id"], "events", provider, "missing", "no event feed")
```

A contributor adding a source should include a synthetic payload, an identity or score disagreement, an expected missing game, the field units and the source's redistribution policy. Distinguish a revision from a new game; reprocessing the same partition must preserve keys. When a provider has a conflicting ID mapping, keep evidence of the conflict and exclude the ambiguous join. An independently licensed data product can use the public software without bundling that product's records in this repository.

## Discovery, queries and evidence

```python
from nba_foundation import Catalog, GameScope

with Catalog("warehouse") as cat:
    print(cat.release_id, cat.datasets())
    print(cat.describe("events"))
    scope = GameScope(game_id="demo-1")
    rows = cat.scan("events", columns=["game_id", "source_order", "kind", "source_sha256"],
                    scope=scope).preview(5)
    print(cat.source(rows[0]["source_sha256"]))
    print(cat.coverage("events", "synthetic", scope))
```

Coverage starts with the games in the selected release and scope. A left join to assessments retains **unassessed** games. The response includes the total expected count, applicable assessed count and status counts. Release scope matters: an archived inventory of finals does not enumerate all future fixtures. The API does not infer a complete schedule from observed event rows.

An AI client can call `discoverCatalog → describeDataset → measureCoverage → previewDataset → getSourceRevision`. Cite the release ID, relation, row key and source digest in its answer. Some historical rows inherit provenance from their partition; cite the partition digest in those cases. A locator can identify an operator-private source. Deploy the loopback server only over data the audience is allowed to see.

## Bulk and distributed analytics

Install the Arrow extra for batch reads. A scan projects columns in DuckDB and filters by canonical game membership before emitting batches.

```python
with Catalog("warehouse") as cat:
    with cat.scan("events", columns=["game_id", "kind"]).batches(65_536) as reader:
        for batch in reader:
            print(batch.num_rows)
```

For Spark or another distributed engine, use the manifest as a file list. Workers need read access to the same immutable object namespace. The plan contains relative object paths, hashes and row counts; an operator chooses the local or object-store prefix.

```python
with Catalog("warehouse") as cat:
    plan = cat.partitions("events")
paths = [warehouse_uri + "/" + f["path"] for f in plan["files"]]
events = spark.read.parquet(*paths).select("game_id", "kind")
```

For a custom local query, use `with cat.connection() as db:` and DuckDB parameter binding. This is a trusted in-process SQL interface.

This path reads physical partitions directly. For a derived relation or game-scoped subset, use `scan.export(new_directory)`; it materializes Parquet plus a receipt containing release, projection, scope, rows and hash. Batches do not promise global order. Previews and exports apply the relation's documented ordering; legacy rows can tie on their provider keys.

## Machine-learning contract

`pregame_home_win/v1` is a reference recipe for an offline supervised task. Each eligible game creates one prediction example. The target is a final home win. The cohort can select a season, stage, game or Eastern game-date range. Team history includes prior game dates from all stages in the target season, even when the requested target cohort is narrower.

- **Decision time** is the release's scheduled tip minus the requested lead (60 minutes by default). Split dates refer to the decision's Eastern date. Unknown tips, absent scores and tied finals are emitted with a reason in the exclusions file.
- **System mode** uses earlier-slate final-score evidence with a recorded receipt, and requires both publication and receipt for a report. A previous slate's result enters team history no earlier than the following Eastern midnight. Target fixtures and their scheduled tips come from the frozen release; replaying historical rescheduling requires the additional schedule-as-observed history.
- **Retrospective mode** assumes an earlier game result was knowable from the next Eastern midnight, including the final version represented in the release. Injury availability follows recorded issue time. This mode supports corrected-history studies; its provenance differs from historical system observation.
- **Labels** stay in a separate table with final-source digest and any evidenced receipt time. The fit file joins only training labels eligible before the train boundary under the named policy. `available_by_split_end` always refers to actual receipt evidence. An empty strict fit set is a valid result.
- **Missingness** is explicit. No history yields zero prior games and a null win rate. Report presence says a document exists; it does not distinguish healthy versus injured players.
- **Artifacts** comprise features, labels, strictly recipe-eligible training rows, exclusions and a recipe receipt with feature names, split dates/counts, label policy, hashes and input release. Join on game ID. Use the named feature columns in the receipt. Carry that receipt into model metadata; fit imputers and scalers only on the training partition.

```sh
nba-foundation demo ml-inputs --training
nba-foundation build ml-inputs ml-warehouse
nba-foundation training-set ml-warehouse train-example \
  --train-end 2020-01-05 --validation-end 2020-01-07 --availability system
```

The fictional ML example yields 8 training, 4 validation and 4 test games, including both classes. To fit a model, read `fit_train.parquet`, select exactly the `feature_columns` from `recipe.json`, and use `home_win` as the label. An encoder must account for missing win rates in the opening slate.

## Extending the storage and service contracts

Format 1 has a closed set of canonical fact tables and an optional historical extension. Changing a required key, unit, timestamp meaning or grain requires a new contract and an explicit reader migration. A nullable field can be introduced with a documented default and dual-read tests. Adding a product to a future extensible manifest should record its namespace and schema version, grain and keys, source and transformation digests, event-time and observed-time semantics, partition inventory, coverage report, access policy reference and upstream product versions. A reader must distinguish an unknown optional extension from an unsupported required contract.

A source revision should invalidate work starting at the smallest provable dependency. A corrected shot affects a game partition and its possessions; an amended outcome also affects later team-history features. The latter can cross a release or split boundary. Freeze the old artifacts, compute replacements and record the affected cohort before advancing the release. A new task should declare its target entity, decision time, prediction horizon, label availability, split policy, supported seasons, exclusion reasons and evaluation unit. For the home-win task, log loss is a natural primary metric on the same held-out games; the catalog produces examples and does not select or promote a model.

## Operating model and scale path

| Current behavior | Growth decision and acceptance |
|---|---|
| Bounded adapter writes and immutable season/stage inputs | Introduce source-specific incremental cursors when capture frequency requires them. Persist the upstream cursor only after raw bytes and receipt are durable. Replay correction, duplicate and out-of-order fixtures in CI. |
| Content-addressed local Parquet and atomic release directories | For shared object storage, publish immutable manifests after all uploaded object digests pass read-back; advance the channel pointer with compare-and-swap. Test a failed upload, concurrent publishers and recovery of an older version. |
| Local DuckDB build and embedded research queries | Prefer direct Parquet workers for large scans. Consider a table format with transactional snapshots or finer partitioning when measured rewrite amplification or concurrent writes justify it. Benchmark scanned bytes, peak memory, correction cost and query P95 on fixed workloads. |
| Offline batch recipe and shared evidence semantics | Add versioned player, possession and sequence recipes with grain-specific time cutoffs, entity-group split policies, feature lineage and labels. Online serving requires a versioned feature computation shared with offline replay and a measured freshness target. |
| Release-pinned loopback HTTP API | A hosted deployment additionally needs authorization by dataset/tenant, source-rights enforcement, quotas, query cancellation, observability and rollback. HTTP previews are intentionally bounded. |
| Manual source scope and historical entity mapping | Add effective-dated provider identity maps, schedule/roster revisions and an applicability register by season/stage/field before widening longitudinal or multi-league claims. |
| Local release verification and public synthetic CI | Track freshness by provider, fixture denominator, rejection rate, correction lag and restore success. Report update time and source observation time separately. Record licensing provenance per source before making data publicly downloadable. |

The initial public interfaces are file based for ingestion, Python and SQL for analysis, Parquet/Arrow for batch systems, and read-only HTTP/OpenAPI for tools. They share the same release and basketball entities. New transports should consume those interfaces and carry their version and coverage metadata through to clients.
