WITH team_game_results AS (
  SELECT
    game_id,
    team_id,
    SUM(pts) AS team_points
  FROM game_details
  GROUP BY game_id, team_id
  ORDER BY game_id, team_id
),
game_winners AS (
  SELECT
    game_id,
    team_id,
    team_points,
    MAX(team_points) OVER(PARTITION BY game_id) AS max_points
  FROM team_game_results
),
team_wins AS (
  SELECT
    game_id,
    team_id,
    CASE WHEN team_points = max_points THEN 1 ELSE 0 END AS did_win
  FROM game_winners
)
SELECT 
  team_id,
  MAX(win_count) AS max_wins_in_90_games
FROM (
  SELECT 
    team_id,
    game_id,
    SUM(did_win) OVER(PARTITION BY team_id ORDER BY game_id 
      ROWS BETWEEN 89 PRECEDING AND CURRENT ROW
    ) AS win_count
  FROM team_wins
) wins_window
GROUP BY team_id
ORDER BY max_wins_in_90_games DESC;
