# Table contract, format 1

Use one newline-delimited JSON object per row. Supply `<table>.ndjson` or `<table>/<partition>.ndjson[.gz]`. Keep basenames unique within a table and use stable season/stage partitions. Keys are strings, game dates are Eastern dates, and instants include timezone offsets. See the [complete typed schema](nba_foundation/schema.py). A missing or unobserved measurement is nullable. Never substitute zero or a file modification time for an unknown fact.

| Table | Grain and interpretation |
|---|---|
| games | One expected final per canonical game ID. Season label uses start and end years. Stage is explicit. Home/away are designated teams. Tip can be unknown. ESPN ID is optional. |
| team_game | One scoring/stat line per game and team, including shot attempts, makes, rebounds and turnovers. |
| player_game | One line per game and player, carrying the team at game time. Minutes are decimal minutes and source precision varies. |
| events | One source action in its original sequence. Use game_id and source_order for order, action_id for provider identity. Coordinates and possession are optional provider measurements. |
| coverage | One assessment per game, dataset and source. Use verified, missing, rejected or not_applicable; include a reason for every non-verified record. An absent assessment means outside the declared inventory. Denominators must identify the selected source, stage and dataset. Different sources covering one game are counted separately. |
| sources | Source digest and locator, plus reception time if known. Provider digests identify the bytes designated by the adapter; preserve its raw-versus-container hashing convention. |
| injury_reports | One linked report revision per game and document digest. published_at is the report issue time; received_at is the earliest evidenced receipt of that revision for the game. Document presence alone says nothing about a particular player's availability. |

`coverage_summary` groups assessments by season, stage, dataset, source and status. `injury_t60_published` selects the latest eligible issue known from report timestamps. `injury_t60_system` also requires evidenced local receipt before or exactly at the cutoff. Both use the tip timestamp recorded in that release. A study of schedule changes must additionally freeze the schedule known at decision time.

## Historical source extension

Optionally supply pinned regular-season Parquet files in `history_events/` following the [ramirobentes/nba_data](https://github.com/ramirobentes/nba_data) layout. IDs must match the games inventory. Each file retains its original bytes and columns in the release objects. In DuckDB, `history_events` combines these partitions by column name. It overlaps with LiveData for some seasons. Choose a source explicitly before counting events.

| Relation | Interpretation |
|---|---|
| field_coverage | Populated and total rows by partition and field. Null, empty string and non-finite numeric values count as unavailable. |
| possessions | Historical rows explicitly flagged as completed possessions. Includes source start/end clocks and home/away side when the source flags exactly one side. |
| lineup_stints | Consecutive rows with the same home/away lineups within a game and period, including zero-duration changes. Ordered by the historical event sequence. |
| lineup_minute_differences | Summed time attributed to a player by historical lineups versus official box minutes. Exposes unmatched sides and discrepancies, including source rounding. |
| possession_differences | Historical possession count for both teams versus the box-score estimate FGA + 0.44 × FTA + turnovers − offensive rebounds. This diagnostic compares two definitions; a positive difference alone does not establish a data error. |

The extension is available only in releases containing historical Parquet. Source-specific field coverage can change across years. Use the field matrix or the upstream notes for any cross-season comparison.
