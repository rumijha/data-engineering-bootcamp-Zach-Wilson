WITH player_games AS (
  SELECT
    game_id,
    player_name,
    pts,
    CASE WHEN pts > 10 THEN 1 ELSE 0 END AS scored_over_10,
    ROW_NUMBER() OVER (ORDER BY game_id) AS rn1,
    ROW_NUMBER() OVER (PARTITION BY CASE WHEN pts > 10 THEN 1 ELSE 0 END ORDER BY game_id) AS rn2
  FROM game_details
  WHERE player_name = 'LeBron James'
),
groups AS (
  SELECT
    game_id,
    scored_over_10,
    rn1,
    rn2,
    rn1 - rn2 AS grp
  FROM player_games
)
SELECT 
  MAX(counts) AS max_consecutive_games_over_10
FROM (
  SELECT 
    COUNT(*) AS counts
  FROM groups
  WHERE scored_over_10 = 1
  GROUP BY grp
) streaks;