-- TRUNCATE TABLE actors_history_scd;
WITH movie_started AS (
    SELECT actorid, actor,
           current_year,
           quality_class,
		   is_active,
           LAG(quality_class, 1) OVER (PARTITION BY actorid ORDER BY current_year) AS prev_quality_class,
		   LAG(is_active, 1) OVER (PARTITION BY actorid ORDER BY current_year) AS prev_is_active
    FROM actors
	WHERE current_year <= 1973
),	 
change_indicator AS (
    SELECT *,
			CASE WHEN quality_class <> prev_quality_class THEN 1
				 WHEN is_active <> prev_is_active THEN 1
				 ELSE 0 
			END AS change_indicator_flag
    FROM movie_started
),
actor_status AS (
	SELECT * ,
			SUM(change_indicator_flag) OVER(PARTITION BY actorid ORDER BY current_year) AS actor_status_flag
	FROM change_indicator
),
actor_history AS (
    SELECT
       		actorid,
			actor,
            quality_class,
            is_active,
            MIN(current_year) AS start_date,
            MAX(current_year) AS end_date,
			1973 as current_year
     FROM actor_status
     GROUP BY actorid, actor, quality_class, actor_status_flag, is_active
     )
	 
INSERT INTO actors_history_scd
SELECT *
FROM actor_history;


-- SELECT *
-- FROM actors_history_scd
-- WHERE actor = 'Brigitte Bardot';