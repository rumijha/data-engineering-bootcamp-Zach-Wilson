from chispa.dataframe_comparer import assert_df_equality
from pyspark.sql.types import (
    StructType, StructField,
    IntegerType, StringType,
    FloatType, ArrayType, BooleanType
)

from ..jobs.actor_job import do_actor_film_transformation

def test_actor_film_transformation(spark):
    # Define nested schema for films array
    film_stats_schema = StructType([
        StructField("filmid", IntegerType(), True),
        StructField("film", StringType(), True),
        StructField("votes", IntegerType(), True),
        StructField("rating", FloatType(), True),
    ])

    # Schema for actors dataframe including array of films
    actor_schema = StructType([
        StructField("actorid", IntegerType(), True),
        StructField("actor", StringType(), True),
        StructField("current_year", IntegerType(), True),
        StructField("quality_class", StringType(), True),
        StructField("films", ArrayType(film_stats_schema), True),
    ])

    # Schema for films dataframe
    films_schema = StructType([
        StructField("filmid", IntegerType(), True),
        StructField("film", StringType(), True),
        StructField("votes", IntegerType(), True),
        StructField("rating", FloatType(), True),
        StructField("year", IntegerType(), True),
        StructField("actorid", IntegerType(), True),
        StructField("actor", StringType(), True),
    ])

    input_actors = [
        (1, "Actor One", 1972, "good", [])  
    ]

    input_films = [
        (101, "Film A", 100, 8.5, 1973, 1, "Actor One"),
        (102, "Film B", 80, 7.5, 1973, 1, "Actor One"),
    ]

    actors_df = spark.createDataFrame(input_actors, schema=actor_schema)
    films_df = spark.createDataFrame(input_films, schema=films_schema)

    actual_df = do_actor_film_transformation(spark, actors_df, films_df)

    expected_data = [
        (1, "Actor One",
         [
             {"filmid": 101, "film": "Film A", "votes": 100, "rating": 8.5},
             {"filmid": 102, "film": "Film B", "votes": 80, "rating": 7.5},
         ],
         "good", True, 1973),
    ]

    # Define expected schema with films as array of structs
    expected_schema = StructType([
        StructField("actorid", IntegerType(), True),
        StructField("actor", StringType(), True),
        StructField("films", ArrayType(film_stats_schema), True),
        StructField("quality_class", StringType(), True),
        StructField("is_active", BooleanType(), True),
        StructField("current_year", IntegerType(), True),
    ])

    expected_df = spark.createDataFrame(expected_data, schema=expected_schema)

    assert_df_equality(actual_df, expected_df, ignore_nullable=True)


def _schemas():
    film_stats_schema = StructType([
        StructField("filmid", IntegerType(), True),
        StructField("film", StringType(), True),
        StructField("votes", IntegerType(), True),
        StructField("rating", FloatType(), True),
    ])
    actor_schema = StructType([
        StructField("actorid", IntegerType(), True),
        StructField("actor", StringType(), True),
        StructField("current_year", IntegerType(), True),
        StructField("quality_class", StringType(), True),
        StructField("films", ArrayType(film_stats_schema), True),
    ])
    films_schema = StructType([
        StructField("filmid", IntegerType(), True),
        StructField("film", StringType(), True),
        StructField("votes", IntegerType(), True),
        StructField("rating", FloatType(), True),
        StructField("year", IntegerType(), True),
        StructField("actorid", IntegerType(), True),
        StructField("actor", StringType(), True),
    ])
    expected_schema = StructType([
        StructField("actorid", IntegerType(), True),
        StructField("actor", StringType(), True),
        StructField("films", ArrayType(film_stats_schema), True),
        StructField("quality_class", StringType(), True),
        StructField("is_active", BooleanType(), True),
        StructField("current_year", IntegerType(), True),
    ])
    return film_stats_schema, actor_schema, films_schema, expected_schema


def test_star_threshold_uses_unrounded_average(spark):
    """An average rating of 8.4 is above 8, so the actor is a star (rounding would make it 'good')."""
    _, actor_schema, films_schema, expected_schema = _schemas()
    actors_df = spark.createDataFrame([], schema=actor_schema)
    films_df = spark.createDataFrame([(201, "Film C", 50, 8.4, 1973, 3, "Actor Three")], schema=films_schema)

    actual_df = do_actor_film_transformation(spark, actors_df, films_df).select("actorid", "quality_class")

    assert actual_df.collect()[0]["quality_class"] == "star"


def test_inactive_actor_is_carried_forward(spark):
    """An actor with no films this year keeps their films and class, becomes inactive, and moves to the new year."""
    _, actor_schema, films_schema, expected_schema = _schemas()
    previous_films = [{"filmid": 301, "film": "Film D", "votes": 10, "rating": 6.5}]
    actors_df = spark.createDataFrame([(4, "Actor Four", 1972, "average", previous_films)], schema=actor_schema)
    films_df = spark.createDataFrame([], schema=films_schema)

    actual_df = do_actor_film_transformation(spark, actors_df, films_df)
    expected_df = spark.createDataFrame(
        [(4, "Actor Four", previous_films, "average", False, 1973)], schema=expected_schema)

    assert_df_equality(actual_df, expected_df, ignore_nullable=True)
