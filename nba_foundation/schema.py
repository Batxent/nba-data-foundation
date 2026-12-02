"""Portable table contract. IDs are strings, dates are Eastern game dates."""

TABLES = {
    "games": "game_id VARCHAR, season VARCHAR, stage VARCHAR, game_date DATE, tip_at TIMESTAMPTZ, home_id VARCHAR, away_id VARCHAR, home_score INTEGER, away_score INTEGER, espn_id VARCHAR, source_sha256 VARCHAR",
    "team_game": "game_id VARCHAR, team_id VARCHAR, points INTEGER, fgm INTEGER, fga INTEGER, three_m INTEGER, three_a INTEGER, ftm INTEGER, fta INTEGER, offensive_rebounds INTEGER, rebounds INTEGER, assists INTEGER, turnovers INTEGER, source_sha256 VARCHAR",
    "player_game": "game_id VARCHAR, team_id VARCHAR, player_id VARCHAR, name VARCHAR, minutes DOUBLE, points INTEGER, fgm INTEGER, fga INTEGER, three_m INTEGER, three_a INTEGER, ftm INTEGER, fta INTEGER, offensive_rebounds INTEGER, rebounds INTEGER, assists INTEGER, turnovers INTEGER, source_sha256 VARCHAR",
    "events": "game_id VARCHAR, source_order INTEGER, action_id VARCHAR, period INTEGER, clock VARCHAR, kind VARCHAR, subtype VARCHAR, team_id VARCHAR, player_id VARCHAR, possession_team VARCHAR, score_home INTEGER, score_away INTEGER, description VARCHAR, x DOUBLE, y DOUBLE, source_sha256 VARCHAR",
    "coverage": "game_id VARCHAR, dataset VARCHAR, source VARCHAR, status VARCHAR, reason VARCHAR, source_sha256 VARCHAR",
    "injury_reports": "game_id VARCHAR, published_at TIMESTAMPTZ, received_at TIMESTAMPTZ, source_sha256 VARCHAR, source_url VARCHAR",
    "sources": "source_sha256 VARCHAR, provider VARCHAR, locator VARCHAR, received_at TIMESTAMPTZ",
}
KEYS = {
    "games": "game_id",
    "team_game": "game_id, team_id",
    "player_game": "game_id, player_id",
    "events": "game_id, source_order",
    "coverage": "game_id, dataset, source",
    "injury_reports": "game_id, source_sha256",
    "sources": "source_sha256, locator",
}
VIEWS = """
CREATE VIEW coverage_summary AS
SELECT season,stage,dataset,source,status,count(*) AS games
FROM coverage JOIN games USING(game_id) GROUP BY ALL;
CREATE VIEW injury_t60_published AS
SELECT r.* FROM injury_reports r JOIN games g USING(game_id)
WHERE published_at <= tip_at - INTERVAL '60 minutes'
QUALIFY row_number() OVER (PARTITION BY game_id ORDER BY published_at DESC, received_at,r.source_sha256)=1;
CREATE VIEW injury_t60_system AS
SELECT r.* FROM injury_reports r JOIN games g USING(game_id)
WHERE greatest(published_at,received_at) <= tip_at - INTERVAL '60 minutes'
AND received_at IS NOT NULL AND published_at IS NOT NULL
QUALIFY row_number() OVER (PARTITION BY game_id ORDER BY published_at DESC,received_at,r.source_sha256)=1;
"""
