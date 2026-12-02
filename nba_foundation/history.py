"""Research views for optional ramirobentes season partitions."""


def add_history(db, parts, files):
    db.execute(
        "CREATE TABLE history_events AS SELECT * FROM read_parquet(?,union_by_name=true)",
        [files],
    )
    if db.execute(
        "SELECT count(*) FROM (SELECT DISTINCT game_id FROM history_events) ANTI JOIN games USING(game_id)"
    ).fetchone()[0]:
        raise ValueError("Historical events contain unknown games")
    db.execute(
        "CREATE TABLE field_coverage (partition VARCHAR, field VARCHAR, populated BIGINT, total BIGINT)"
    )
    for part, file in zip(parts, files, strict=True):
        types = db.execute("DESCRIBE SELECT * FROM read_parquet(?)", [file]).fetchall()
        counts = []
        for name, kind, *_ in types:
            ident = '"' + name.replace('"', '""') + '"'
            if kind in ("DOUBLE", "FLOAT"):
                counts.append(f"count(*) FILTER (WHERE isfinite({ident}))")
            elif kind == "VARCHAR":
                counts.append(f"count(nullif({ident},''))")
            else:
                counts.append(f"count({ident})")
        result = db.execute(
            f"SELECT count(*),{','.join(counts)} FROM read_parquet(?)", [file]
        ).fetchone()
        db.executemany(
            "INSERT INTO field_coverage VALUES (?,?,?,?)",
            [
                (part["partition"], col[0], n, result[0])
                for col, n in zip(types, result[1:], strict=True)
            ],
        )
    db.execute("""
        CREATE VIEW possessions AS SELECT game_id,period,number_event AS end_sequence,
          start_poss AS start_clock,clock AS end_clock,
          CASE WHEN poss_home=1 AND poss_away=0 THEN 'home'
               WHEN poss_away=1 AND poss_home=0 THEN 'away' END AS offense
        FROM history_events WHERE possession=1;

        CREATE VIEW lineup_stints AS
        WITH transitions AS (
          SELECT *,CASE WHEN (lineup_home,lineup_away) IS DISTINCT FROM
            lag((lineup_home,lineup_away)) OVER w THEN 1 ELSE 0 END AS changed
          FROM history_events WINDOW w AS (PARTITION BY game_id,period ORDER BY number_event)
        ), numbered AS (
          SELECT *,sum(changed) OVER(PARTITION BY game_id,period ORDER BY number_event
              ROWS UNBOUNDED PRECEDING) AS stint FROM transitions
        )
        SELECT game_id,period,stint,lineup_home,lineup_away,min(number_event) AS first_sequence,
               max(number_event) AS last_sequence,sum(secs_played) AS seconds
        FROM numbered GROUP BY ALL;

        CREATE VIEW history_lineup_seconds AS SELECT game_id,lineup_home,lineup_away,
                sum(secs_played) AS seconds FROM history_events WHERE secs_played>0 GROUP BY ALL;

        CREATE VIEW lineup_minute_differences AS
        WITH players AS (
          SELECT game_id, unnest(regexp_extract_all(coalesce(lineup_home,'')||', '||
              coalesce(lineup_away,''),'(?:^|, )([0-9]+) ',1)) AS player_id,seconds
          FROM history_lineup_seconds
        ), played AS (SELECT game_id,player_id,sum(seconds)/60 AS lineup_minutes FROM players GROUP BY ALL),
        boxes AS (SELECT p.* FROM player_game p WHERE EXISTS
            (SELECT 1 FROM history_events h WHERE h.game_id=p.game_id))
        SELECT coalesce(p.game_id,b.game_id) AS game_id,coalesce(p.player_id,b.player_id) AS player_id,
               p.lineup_minutes,b.minutes AS box_minutes,coalesce(p.lineup_minutes,0)-b.minutes AS difference
        FROM played p FULL JOIN boxes b USING(game_id,player_id);

        CREATE VIEW possession_differences AS
        WITH historical AS (SELECT game_id,count(*) AS parsed FROM possessions GROUP BY game_id),
        boxes AS (SELECT game_id,CASE WHEN count(offensive_rebounds)=2
          THEN sum(fga+0.44*fta+turnovers-offensive_rebounds) END AS estimated FROM team_game GROUP BY game_id)
        SELECT game_id,parsed,estimated,parsed-estimated AS difference FROM historical JOIN boxes USING(game_id);
    """)
