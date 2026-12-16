from pyspark.sql import SparkSession
from pyspark.sql.window import Window
from pyspark.sql.functions import lag, col, lit, when, sum as spark_sum, min as spark_min, max as spark_max

def do_actor_history_transformation(spark, actors_df):
    # Filter actors by current_year <= 1973
    movie_started_df = actors_df.filter(col("current_year") <= 1973)

    # Define window partitioned by actorid (names are not unique) ordered by current_year
    window_spec = Window.partitionBy("actorid").orderBy("current_year")

    # Add lag columns for quality_class and is_active
    lag_quality = lag("quality_class", 1).over(window_spec)
    lag_active = lag("is_active", 1).over(window_spec)

    with_lags = movie_started_df.withColumn("prev_quality_class", lag_quality)\
                                .withColumn("prev_is_active", lag_active)

    # Add change indicator flag
    change_indicator_df = with_lags.withColumn(
        "change_indicator_flag",
        when(col("quality_class") != col("prev_quality_class"), 1)
        .when(col("is_active") != col("prev_is_active"), 1)
        .otherwise(0)
    )

    # Add actor_status_flag as cumulative sum over partition & order
    window_spec_cumsum = Window.partitionBy("actorid").orderBy("current_year").rowsBetween(Window.unboundedPreceding, 0)
    actor_status_df = change_indicator_df.withColumn(
        "actor_status_flag",
        spark_sum("change_indicator_flag").over(window_spec_cumsum)
    )

    # Aggregate actor history based on actor_status_flag
    actor_history_df = actor_status_df.groupBy(
        "actorid", "actor", "quality_class", "actor_status_flag", "is_active"
    ).agg(
        spark_min("current_year").alias("start_date"),
        spark_max("current_year").alias("end_date")
    ).withColumn(
        "current_year", lit(1973)
    ).select(
        "actorid", "actor", "quality_class", "is_active", "start_date", "end_date", "current_year"
    )

    return actor_history_df


def main():
    spark = SparkSession.builder \
        .master("local") \
        .appName("actor_history_scd") \
        .getOrCreate()

    actors_df = spark.table("actors")  

    output_df = do_actor_history_transformation(spark, actors_df)
    output_df.write.mode("overwrite").insertInto("actors_history_scd")


if __name__ == "__main__":
    main()
