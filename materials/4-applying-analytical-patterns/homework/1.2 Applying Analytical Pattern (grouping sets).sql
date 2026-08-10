CREATE TABLE game_dashboard AS
SELECT
    CASE
        WHEN GROUPING(gd.player_name) = 0 AND GROUPING(team_id) = 0 THEN 'player_team'
        WHEN GROUPING(gd.player_name) = 0 AND GROUPING(season) = 0 THEN 'player_season'
        WHEN GROUPING(team_id) = 0 THEN 'team'
    END AS aggregation_level,
    COALESCE(gd.player_name, '(overall)') AS player_name,
	team_id,
	season,
    SUM(gd.pts) AS total_points,
    COUNT(*) AS games_played
FROM game_details gd
JOIN player_seasons ps ON ps.player_name = gd.player_name
GROUP BY GROUPING SETS (
    (gd.player_name, team_id),   
    (gd.player_name, season),     
    (team_id)                  
)
ORDER BY aggregation_level, total_points;


-- Analysis Queries
-- Player who scored the most points playing for one team
SELECT player_name
FROM game_dashboard
WHERE total_points = (SELECT MAX(total_points) FROM game_dashboard
					WHERE aggregation_level = 'player_team' AND team_id = 1610612743);

-- Player who scored the most points in one season
SELECT DISTINCT player_name
FROM game_dashboard
WHERE total_points = (SELECT MAX(total_points) FROM game_dashboard
					WHERE aggregation_level = 'player_season' AND season = 2022);

-- which team has won the most games
SELECT team_id
FROM game_dashboard
WHERE total_points = (SELECT MAX(total_points) FROM game_dashboard
					WHERE aggregation_level = 'team');
