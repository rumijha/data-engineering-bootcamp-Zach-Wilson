-- Longest streak of consecutive games in which LeBron James scored more than 10 points.
-- Gaps and islands: within a streak, the overall row number and the row number among
-- same-outcome games rise together, so their difference stays constant.
WITH lebron_games AS (
    SELECT DISTINCT ON (gd.game_id)
           gd.game_id,
           g.game_date_est,
           COALESCE(gd.pts, 0) AS pts
    FROM game_details gd
    JOIN games g ON g.game_id = gd.game_id
    WHERE gd.player_name = 'LeBron James'
      AND gd.min IS NOT NULL            -- only games he actually played
    ORDER BY gd.game_id
),
flagged AS (
    SELECT game_id,
           game_date_est,
           CASE WHEN pts > 10 THEN 1 ELSE 0 END AS scored_over_10,
           ROW_NUMBER() OVER (ORDER BY game_date_est, game_id) AS rn_all,
           ROW_NUMBER() OVER (PARTITION BY CASE WHEN pts > 10 THEN 1 ELSE 0 END
                              ORDER BY game_date_est, game_id) AS rn_flag
    FROM lebron_games
),
streaks AS (
    SELECT rn_all - rn_flag     AS streak_id,
           COUNT(*)             AS games,
           MIN(game_date_est)   AS streak_start,
           MAX(game_date_est)   AS streak_end
    FROM flagged
    WHERE scored_over_10 = 1
    GROUP BY rn_all - rn_flag
)
SELECT games AS max_consecutive_games_over_10, streak_start, streak_end
FROM streaks
ORDER BY games DESC
LIMIT 1;
