-- Most games a team won in any 90-game stretch.
-- Each game appears once per team (home and visitor), ordered by game date.
WITH team_games AS (
    SELECT home_team_id AS team_id, game_date_est, game_id,
           home_team_wins AS did_win
    FROM games
    UNION ALL
    SELECT visitor_team_id AS team_id, game_date_est, game_id,
           1 - home_team_wins AS did_win
    FROM games
),
rolling AS (
    SELECT team_id,
           game_date_est,
           SUM(did_win) OVER (
               PARTITION BY team_id
               ORDER BY game_date_est, game_id
               ROWS BETWEEN 89 PRECEDING AND CURRENT ROW
           ) AS wins_in_last_90
    FROM team_games
)
SELECT team_id,
       MAX(wins_in_last_90) AS max_wins_in_90_games
FROM rolling
GROUP BY team_id
ORDER BY max_wins_in_90_games DESC;
