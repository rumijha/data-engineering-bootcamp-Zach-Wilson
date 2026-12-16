-- Aggregates NBA game data at three grains in one pass with GROUPING SETS.
-- game_details is deduplicated first, and season and wins come from the games table
-- (joining player_seasons would repeat every game once per season the player played).

-- DROP TABLE game_dashboard;
CREATE TABLE game_dashboard AS
WITH deduped AS (
    SELECT *,
           ROW_NUMBER() OVER (PARTITION BY game_id, team_id, player_id) AS row_num
    FROM game_details
),
player_games AS (
    SELECT d.game_id,
           d.team_id,
           d.player_name,
           g.season,
           COALESCE(d.pts, 0) AS pts,
           CASE WHEN d.team_id = g.home_team_id    THEN g.home_team_wins = 1
                WHEN d.team_id = g.visitor_team_id THEN g.home_team_wins = 0
           END AS team_won
    FROM deduped d
    JOIN games g ON g.game_id = d.game_id
    WHERE d.row_num = 1
)
SELECT
    CASE
        WHEN GROUPING(player_name) = 0 AND GROUPING(team_id) = 0 THEN 'player_team'
        WHEN GROUPING(player_name) = 0 AND GROUPING(season) = 0  THEN 'player_season'
        WHEN GROUPING(team_id) = 0                               THEN 'team'
    END                                                AS aggregation_level,
    COALESCE(player_name, '(overall)')                 AS player_name,
    team_id,
    season,
    SUM(pts)                                           AS total_points,
    COUNT(DISTINCT game_id)                            AS games_played,
    COUNT(DISTINCT CASE WHEN team_won THEN game_id END) AS games_won
FROM player_games
GROUP BY GROUPING SETS (
    (player_name, team_id),
    (player_name, season),
    (team_id)
);


-- Who scored the most points playing for one team?
SELECT player_name, team_id, total_points
FROM game_dashboard
WHERE aggregation_level = 'player_team'
ORDER BY total_points DESC
LIMIT 1;

-- Who scored the most points in one season?
SELECT player_name, season, total_points
FROM game_dashboard
WHERE aggregation_level = 'player_season'
ORDER BY total_points DESC
LIMIT 1;

-- Which team has won the most games?
SELECT team_id, games_won, games_played
FROM game_dashboard
WHERE aggregation_level = 'team'
ORDER BY games_won DESC
LIMIT 1;
