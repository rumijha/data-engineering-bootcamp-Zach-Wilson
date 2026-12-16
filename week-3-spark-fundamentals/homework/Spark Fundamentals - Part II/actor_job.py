from pyspark.sql import SparkSession

query = """
WITH last_year AS (
    SELECT * 
    FROM actors
    WHERE current_year = 1972
), 
this_year AS (
    SELECT
        actorid,
        actor,
        ARRAY_AGG(STRUCT(filmid, film, votes, rating)) AS films,
        AVG(rating) AS avg_rating,
        year
    FROM actor_films
    WHERE year = 1973
    GROUP BY actorid, actor, year
)
SELECT
    COALESCE(ty.actorid, ly.actorid) as actorid,
    COALESCE(ty.actor, ly.actor) as actor,        
    CASE
        WHEN ly.films IS NULL THEN ty.films
        WHEN ty.year IS NOT NULL THEN concat(ly.films, ty.films)
        ELSE ly.films
    END as films,
    CASE 
        WHEN ty.year IS NOT NULL THEN
            CASE 
                WHEN avg_rating > 8 THEN 'star'
                WHEN avg_rating > 7 THEN 'good'
                WHEN avg_rating > 6 THEN 'average'
                ELSE 'bad' 
            END
        ELSE ly.quality_class
    END as quality_class,   
    ty.year IS NOT NULL as is_active,
    COALESCE(ty.year, ly.current_year + 1) AS current_year
FROM this_year ty
FULL OUTER JOIN last_year ly ON ly.actorid = ty.actorid
"""

def do_actor_film_transformation(spark, dataframe_actors, dataframe_films):
    dataframe_actors.createOrReplaceTempView("actors")
    dataframe_films.createOrReplaceTempView("actor_films")
    return spark.sql(query)

def main():
    spark = SparkSession.builder \
        .master("local") \
        .appName("actor_film_scd") \
        .getOrCreate()
    
    actors_df = spark.table("actors") 
    films_df = spark.table("actor_films")
    
    output_df = do_actor_film_transformation(spark, actors_df, films_df)
    output_df.write.mode("overwrite").insertInto("actors")


if __name__ == "__main__":
    main()
