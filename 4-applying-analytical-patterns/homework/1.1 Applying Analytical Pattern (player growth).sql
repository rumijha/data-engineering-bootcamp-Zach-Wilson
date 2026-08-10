-- DROP TABLE player_tracking;
CREATE TABLE player_tracking (
    player_name     TEXT,
    first_game_year   INTEGER,
    last_game_year    INTEGER,
    yearly_active_state TEXT, 
    year_active        INTEGER[],
    current_season      INTEGER,
    PRIMARY KEY(player_name, current_season)
);

-- TRUNCATE TABLE player_tracking;
INSERT INTO player_tracking
WITH last_season AS (
    SELECT * FROM player_tracking
    WHERE current_season = 2000
),
this_season AS (
    SELECT
          player_name,
          season AS current_season,
          COUNT(1)
		  FROM player_seasons
    WHERE season = 2001
    GROUP BY player_name, season
)
SELECT COALESCE(ts.player_name, ls.player_name)              AS player_name,
       COALESCE(ls.first_game_year, ts.current_season)       AS first_game_year,
       COALESCE(ts.current_season, ls.last_game_year)        AS last_active_date,
       CASE
           WHEN ls.player_name IS NULL THEN 'New'
           WHEN ls.last_game_year = ts.current_season - 1 THEN 'Continued Playing'
           WHEN ls.last_game_year < ts.current_season - 1 THEN 'Returned from Retirement'
           WHEN ts.current_season IS NULL AND ls.last_game_year = ls.current_season THEN 'Retired'
           ELSE 'Stayed Retired'
	   END                                           		  AS yearly_active_state, 
	    COALESCE(ls.year_active, ARRAY[]::INTEGER[]) || 
			CASE WHEN ts.player_name IS NOT NULL THEN ARRAY[ts.current_season]
            	 ELSE ARRAY[]::INTEGER[]
            END AS year_active,
        COALESCE(ts.current_season, ls.current_season + 1) as current_season
FROM this_season ts
FULL OUTER JOIN last_season ls ON ts.player_name = ls.player_name;


-- SELECT * from player_tracking 
-- where 
-- -- yearly_active_state = 'Resurrected'
-- -- current_season = 2001
-- -- player_name = 'Dominique Wilkins' 
-- player_name = 'Anthony Avent'
-- ORDER BY current_season;
