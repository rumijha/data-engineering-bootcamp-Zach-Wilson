-- Loads one year into the cumulative actors table: last year's snapshot (1972) + this year's films (1973).
-- Run once per year, moving both years forward by one, to build the full table (1970-2021).
-- TRUNCATE TABLE actors;
WITH last_year AS (
    SELECT * 
    FROM actors
	WHERE current_year = 1972
), 
this_year AS (
    SELECT
        actorid,
        actor,
        ARRAY_AGG(ROW(filmid, film, votes, rating)::film_stats) AS films,
        AVG(rating) AS avg_rating,
		year
    FROM actor_films
    WHERE year = 1973
    GROUP BY actorid, actor, year
)

INSERT INTO actors
SELECT
        COALESCE(ty.actorid, ly.actorid) as actorid,
        COALESCE(ty.actor, ly.actor) as actor,        
        CASE WHEN ly.films IS NULL THEN ty.films
			 WHEN ty.year IS NOT NULL THEN ly.films || ty.films
             ELSE ly.films
        END as films,
        CASE WHEN ty.year IS NOT NULL THEN
                 (CASE WHEN avg_rating > 8 THEN 'star'
                       WHEN avg_rating > 7 THEN 'good'
                       WHEN avg_rating > 6 THEN 'average'
                       ELSE 'bad' 
                    END)::quality_class
             ELSE ly.quality_class
        END as quality_class,	
        ty.year IS NOT NULL as is_active,
        COALESCE(ty.year, ly.current_year+1) AS current_year
FROM this_year ty
FULL OUTER JOIN last_year ly ON ly.actorid = ty.actorid;




-- select * from actors where actorid = 'nm0000012' order by current_year;

