from pyspark.sql.types import (StructType, StructField, IntegerType, StringType, BooleanType)
from chispa.dataframe_comparer import assert_df_equality
from pyspark.sql import Row

from ..jobs.actor_history_job import do_actor_history_transformation

def test_actor_history_transformation(spark):
    schema = StructType([
        StructField("actorid", IntegerType(), True),
        StructField("actor", StringType(), True),
        StructField("quality_class", StringType(), True),
        StructField("is_active", BooleanType(), True),
        StructField("current_year", IntegerType(), True),
    ])

    input_data = [
        (1, "Actor One", "good", True, 1971),
        (1, "Actor One", "good", True, 1972),
        (1, "Actor One", "star", True, 1973),
        (2, "Actor Two", "average", False, 1972),
        (2, "Actor Two", "bad", False, 1973),
    ]

    actors_df = spark.createDataFrame(input_data, schema=schema)

    actual_df = do_actor_history_transformation(spark, actors_df)

    expected_data = [
        (1, "Actor One", "good", True, 1971, 1972, 1973),
        (1, "Actor One", "star", True, 1973, 1973, 1973),
        (2, "Actor Two", "average", False, 1972, 1972, 1973),
        (2, "Actor Two", "bad", False, 1973, 1973, 1973),
    ]

    expected_schema = StructType([
        StructField("actorid", IntegerType(), True),
        StructField("actor", StringType(), True),
        StructField("quality_class", StringType(), True),
        StructField("is_active", BooleanType(), True),
        StructField("start_date", IntegerType(), True),
        StructField("end_date", IntegerType(), True),
        StructField("current_year", IntegerType(), True),
    ])

    expected_df = spark.createDataFrame(expected_data, schema=expected_schema)

    assert_df_equality(actual_df, expected_df, ignore_nullable=True, ignore_row_order=True)


def test_actors_with_same_name_stay_separate(spark):
    """Two different actors who share a name must keep separate histories."""
    schema = StructType([
        StructField("actorid", IntegerType(), True),
        StructField("actor", StringType(), True),
        StructField("quality_class", StringType(), True),
        StructField("is_active", BooleanType(), True),
        StructField("current_year", IntegerType(), True),
    ])
    input_data = [
        (1, "Jesse James", "good", True, 1972),
        (1, "Jesse James", "good", True, 1973),
        (2, "Jesse James", "bad", True, 1972),
        (2, "Jesse James", "bad", True, 1973),
    ]
    actual_df = do_actor_history_transformation(spark, spark.createDataFrame(input_data, schema=schema))

    expected_schema = StructType([
        StructField("actorid", IntegerType(), True),
        StructField("actor", StringType(), True),
        StructField("quality_class", StringType(), True),
        StructField("is_active", BooleanType(), True),
        StructField("start_date", IntegerType(), True),
        StructField("end_date", IntegerType(), True),
        StructField("current_year", IntegerType(), True),
    ])
    expected_df = spark.createDataFrame([
        (1, "Jesse James", "good", True, 1972, 1973, 1973),
        (2, "Jesse James", "bad", True, 1972, 1973, 1973),
    ], schema=expected_schema)

    assert_df_equality(actual_df, expected_df, ignore_nullable=True, ignore_row_order=True)
