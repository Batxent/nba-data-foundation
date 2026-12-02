"""Versioned offline home-win cohort, feature availability, labels and splits."""

import json
from datetime import date
from pathlib import Path

import duckdb

from .catalog import GameScope, output_directory
from .release import checksum, literal

RECIPE = "pregame_home_win/v1"
FEATURES = [
    "home_prior_games",
    "home_win_rate",
    "away_prior_games",
    "away_win_rate",
    "has_injury_report",
]

# Group observations at identical availability times before computing cumulative
# totals. An ASOF join must have one row per team and availability instant.
HISTORY = """
WITH receipts AS (
    SELECT source_sha256,min(received_at) AS received FROM sources GROUP BY 1
), outcomes AS (
    SELECT g.*, (g.game_date+1)::TIMESTAMP AT TIME ZONE 'America/New_York' AS next_day,
        r.received FROM games g LEFT JOIN receipts r USING(source_sha256)
    WHERE g.home_score IS NOT NULL AND g.away_score IS NOT NULL AND g.home_score<>g.away_score
), observation AS (
    SELECT *,CASE WHEN ?='retrospective' THEN next_day
                  WHEN received IS NOT NULL AND (tip_at IS NULL OR received>=tip_at) THEN greatest(next_day,received) END AS known_at
    FROM outcomes
), sides AS (
    SELECT season,home_id AS team_id,known_at,(home_score>away_score)::INT AS won FROM observation
    UNION ALL SELECT season,away_id,known_at,(away_score>home_score)::INT FROM observation
), increments AS (
    SELECT season,team_id,known_at,count(*) AS n,sum(won) AS wins FROM sides
    WHERE known_at IS NOT NULL GROUP BY ALL
)
SELECT season,team_id,known_at,sum(n) OVER w AS prior_games,sum(wins) OVER w AS prior_wins
FROM increments WINDOW w AS (PARTITION BY season,team_id ORDER BY known_at)
"""


def export_home_win(
    catalog,
    destination,
    scope=GameScope(),
    *,
    train_end: date,
    validation_end: date,
    availability="system",
    lead_minutes=60,
):
    if availability not in ("system", "retrospective"):
        raise ValueError("Availability must be system or retrospective")
    if validation_end <= train_end or not 1 <= lead_minutes <= 7 * 24 * 60:
        raise ValueError(
            "Require increasing split dates and a lead from 1 to 10080 minutes"
        )
    games, params = scope.games()
    with output_directory(destination) as out, catalog.connection() as db:
        db.execute(
            f"""CREATE TEMP TABLE cohort AS SELECT *,
            tip_at - ? * INTERVAL '1 minute' AS decision_at,
            (decision_at AT TIME ZONE 'America/New_York')::DATE AS decision_date,
            CASE WHEN decision_date IS NULL THEN NULL WHEN decision_date<=? THEN 'train' WHEN decision_date<=? THEN 'validation' ELSE 'test' END AS split,
            CASE WHEN tip_at IS NULL THEN 'missing_tip'
                 WHEN home_score IS NULL OR away_score IS NULL THEN 'missing_score'
                 WHEN home_score=away_score THEN 'tied_final' END AS excluded
            FROM ({games})""",
            [lead_minutes, train_end, validation_end, *params],
        )
        db.execute("CREATE TEMP TABLE history AS " + HISTORY, [availability])
        db.execute(
            """CREATE TEMP TABLE features AS SELECT
            t.game_id,t.game_date,t.split,t.decision_at,t.home_id,t.away_id,
            h.known_at AS home_history_available_at,a.known_at AS away_history_available_at,
            coalesce(h.prior_games,0)::BIGINT AS home_prior_games,h.prior_wins/h.prior_games AS home_win_rate,
            coalesce(a.prior_games,0)::BIGINT AS away_prior_games,a.prior_wins/a.prior_games AS away_win_rate,
            report.source_sha256 AS report_sha256,report.source_sha256 IS NOT NULL AS has_injury_report
            FROM (SELECT * FROM cohort WHERE excluded IS NULL) t
            ASOF LEFT JOIN history h ON t.season=h.season AND t.home_id=h.team_id AND t.decision_at>=h.known_at
            ASOF LEFT JOIN history a ON t.season=a.season AND t.away_id=a.team_id AND t.decision_at>=a.known_at
            LEFT JOIN LATERAL (SELECT r.source_sha256 FROM injury_reports r WHERE r.game_id=t.game_id
                  AND r.published_at<=t.decision_at AND (?='retrospective' OR r.received_at<=t.decision_at)
                  ORDER BY r.published_at DESC,r.received_at,r.source_sha256 LIMIT 1) report ON true""",
            [availability],
        )
        # Training and validation labels may only enter a historical fit if they
        # had been acquired by the split boundary. Test is an open-ended holdout.
        db.execute(
            """CREATE TEMP TABLE labels AS WITH observed AS (
            SELECT t.*,CASE WHEN s.received_at>=t.tip_at THEN s.received_at END AS label_available_at
            FROM cohort t LEFT JOIN (SELECT source_sha256,min(received_at) AS received_at FROM sources GROUP BY 1) s
            USING(source_sha256) WHERE excluded IS NULL)
            SELECT game_id,split,(home_score>away_score)::INT AS home_win,label_available_at,source_sha256 AS label_source_sha256,
                CASE split WHEN 'train' THEN (CAST(? AS DATE)+1)::TIMESTAMP AT TIME ZONE 'America/New_York'
                WHEN 'validation' THEN (CAST(? AS DATE)+1)::TIMESTAMP AT TIME ZONE 'America/New_York'
                END AS split_boundary,
                CASE WHEN split_boundary IS NOT NULL THEN coalesce(label_available_at < split_boundary,false) END AS available_by_split_end,
                CASE WHEN ?='system' THEN available_by_split_end
                     ELSE ((game_date+1)::TIMESTAMP AT TIME ZONE 'America/New_York') < split_boundary END AS eligible_for_fit
                FROM observed""",
            [train_end, validation_end, availability],
        )
        files = {}
        for name, query in (
            ("features", "SELECT * FROM features"),
            ("labels", "SELECT * FROM labels"),
            (
                "fit_train",
                "SELECT game_id,"
                + ",".join(FEATURES)
                + ",home_win FROM features JOIN labels USING(game_id,split) WHERE split='train' AND eligible_for_fit",
            ),
            (
                "excluded",
                "SELECT game_id,game_date,split,excluded AS reason FROM cohort WHERE excluded IS NOT NULL",
            ),
        ):
            path = out / (name + ".parquet")
            db.execute(
                f"COPY ({query} ORDER BY game_id) TO {literal(path)} (FORMAT PARQUET,COMPRESSION ZSTD)"
            )
            files[path.name] = checksum(path)
        counts = dict(
            db.execute("SELECT split,count(*) FROM features GROUP BY 1").fetchall()
        )
        receipt = dict(
            recipe=RECIPE,
            implementation_sha256={
                f: checksum(Path(__file__).with_name(f))
                for f in ("training.py", "catalog.py")
            },
            duckdb_version=duckdb.__version__,
            release_id=catalog.release_id,
            scope=scope.record(),
            availability=availability,
            lead_minutes=lead_minutes,
            train_end=str(train_end),
            validation_end=str(validation_end),
            feature_columns=FEATURES,
            label_column="home_win",
            join_key="game_id",
            split_counts={s: counts.get(s, 0) for s in ("train", "validation", "test")},
            excluded_games=db.execute(
                "SELECT count(*) FROM cohort WHERE excluded IS NOT NULL"
            ).fetchone()[0],
            observed_fit_labels=dict(
                db.execute(
                    "SELECT split,count(*) FROM labels WHERE available_by_split_end GROUP BY 1"
                ).fetchall()
            ),
            history_scope="all stages of the target season, prior Eastern game dates",
            split_clock="decision_at in America/New_York",
            excluded_by_reason=dict(
                db.execute(
                    "SELECT excluded,count(*) FROM cohort WHERE excluded IS NOT NULL GROUP BY 1"
                ).fetchall()
            ),
            fit_rows=db.execute(
                "SELECT count(*) FROM labels WHERE split='train' AND eligible_for_fit"
            ).fetchone()[0],
            fit_label_policy=(
                "recorded final-score receipt"
                if availability == "system"
                else "assume final available at next Eastern midnight"
            ),
            files=files,
        )
        (out / "recipe.json").write_text(json.dumps(receipt, indent=2) + "\n")
        return receipt
