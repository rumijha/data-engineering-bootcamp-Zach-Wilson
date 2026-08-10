WITH last_season AS (
    SELECT * FROM players
    WHERE current_season = 2000

), this_season AS (
     SELECT * FROM player_seasons
    WHERE season = 2001
)
INSERT INTO players
SELECT
        COALESCE(ts.player_name, ls.player_name) as player_name,
        COALESCE(ts.height, ls.height) as height,
        COALESCE(ts.college, ls.college) as college,
        COALESCE(ts.country, ls.country) as country,
        COALESCE(ts.draft_year, ls.draft_year) as draft_year,
        COALESCE(ts.draft_round, ls.draft_round) as draft_round,
        COALESCE(ts.draft_number, ls.draft_number) as draft_number,
		CASE WHEN ls.seasons IS NULL THEN
			ARRAY[ROW(
				ts.season,
				ts.gp,
				ts.pts,
				ts.reb,
				ts.ast				
			)::season_stats]
			WHEN ls.seasons IS NOT NULL THEN
			ls.seasons ||
			ARRAY[ROW(
				ts.season,
				ts.gp,
				ts.pts,
				ts.reb,
				ts.ast				
			)::season_stats]
			ELSE ls.seasons END AS season,
        -- COALESCE(ls.seasons,
        --     ARRAY[]::season_stats[]
        --     ) || CASE WHEN ts.season IS NOT NULL THEN
        --         ARRAY[ROW(
        --         ts.season,
        --         ts.pts,
        --         ts.ast,
        --         ts.reb, ts.weight)::season_stats]
        --         ELSE ARRAY[]::season_stats[] END
        --     as seasons,
         CASE
             WHEN ts.season IS NOT NULL THEN
                 (CASE WHEN ts.pts > 20 THEN 'star'
                    WHEN ts.pts > 15 THEN 'good'
                    WHEN ts.pts > 10 THEN 'average'
                    ELSE 'bad' END)::scoring_class
             ELSE ls.scoring_class
         END as scoring_class,
		 CASE WHEN ts.season IS NOT NULL THEN 0
		 	ELSE ls.years_since_last_active+1
			 END as years_since_last_active,
         ts.season IS NOT NULL as is_active,
         2001 AS current_season
    FROM last_season ls
    FULL OUTER JOIN this_season ts
    ON ls.player_name = ts.player_name;


	-- TRUNCATE TABLE players;

	-- select * from players

