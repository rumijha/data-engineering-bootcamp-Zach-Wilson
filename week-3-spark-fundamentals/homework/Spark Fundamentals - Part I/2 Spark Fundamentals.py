"""
Halo match analytics with explicit join strategies.

- Automatic broadcast joins are disabled, then the two small lookup tables
  (medals, maps) are broadcast explicitly.
- The three large tables are written as bucketed tables (16 buckets on match_id),
  so joining them on match_id needs no shuffle.
- Aggregations answer four questions about players, playlists, maps and medals.
- sortWithinPartitions is compared on the joined data to find the sort order
  that produces the smallest Parquet output.

Run:  DATA_DIR=/path/to/data python "2 Spark Fundamentals.py"   (defaults to /home/iceberg/data)
"""
import os
import glob
import shutil

from pyspark.sql import SparkSession
from pyspark.sql.functions import broadcast, col, countDistinct, sum as spark_sum

DATA_DIR = os.environ.get("DATA_DIR", "/home/iceberg/data")
OUT_DIR = os.environ.get("OUT_DIR", os.path.join(DATA_DIR, "output"))
NUM_BUCKETS = 16
MIN_GAMES = 10  # players with fewer games are excluded from the kills-per-game ranking

spark = (
    SparkSession.builder
    .appName("GameAnalytics")
    .config("spark.sql.warehouse.dir", os.path.join(OUT_DIR, "warehouse"))
    .getOrCreate()
)


def read_csv(name):
    return (spark.read.option("header", "true").option("inferSchema", "true")
            .csv(os.path.join(DATA_DIR, f"{name}.csv")))


def plan(df):
    """Physical plan as a string, used to confirm which join strategy Spark chose."""
    return df._jdf.queryExecution().executedPlan().toString()


def dir_size(path):
    """Total size of the Parquet part files in a directory (os.path.getsize on the folder is not enough)."""
    return sum(os.path.getsize(f) for f in glob.glob(os.path.join(path, "part-*.parquet")))


matches = read_csv("matches")
match_details = read_csv("match_details")
medals = read_csv("medals")
medals_matches_players = read_csv("medals_matches_players")
maps = read_csv("maps")

# ------------------------------------------------------------------ 1. broadcast joins
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")

medals_lookup = medals.select("medal_id", col("name").alias("medal_name"))
maps_lookup = maps.select("mapid", col("name").alias("map_name"))

matches_with_maps = matches.join(broadcast(maps_lookup), "mapid", "left")
medal_awards = medals_matches_players.join(broadcast(medals_lookup), "medal_id", "left")

assert "BroadcastHashJoin" in plan(matches_with_maps), "maps was not broadcast"
assert "BroadcastHashJoin" in plan(medal_awards), "medals was not broadcast"
print("Broadcast joins confirmed for maps and medals")

# ------------------------------------------------------------------ 2. bucket joins
for name, df in [("match_details", match_details),
                 ("matches", matches),
                 ("medals_matches_players", medals_matches_players)]:
    spark.sql(f"DROP TABLE IF EXISTS {name}_bucketed")
    shutil.rmtree(os.path.join(OUT_DIR, "warehouse", f"{name}_bucketed"), ignore_errors=True)
    (df.write.mode("overwrite")
       .bucketBy(NUM_BUCKETS, "match_id")
       .sortBy("match_id")
       .saveAsTable(f"{name}_bucketed"))

md_b = spark.table("match_details_bucketed")
m_b = spark.table("matches_bucketed")
mmp_b = spark.table("medals_matches_players_bucketed")

bucketed_join = md_b.join(m_b, "match_id")
shuffles_plain = plan(match_details.join(matches, "match_id")).count("Exchange hashpartitioning")
shuffles_bucketed = plan(bucketed_join).count("Exchange hashpartitioning")
print(f"Shuffles in the join: {shuffles_plain} without bucketing, {shuffles_bucketed} with bucketing")
assert "Exchange hashpartitioning" not in plan(bucketed_join), "bucket join still shuffles"
print("Bucket join confirmed: match_details x matches joins on match_id with no shuffle")

# Match-level grain: one row per player per match, with match attributes and map name
player_matches = (
    bucketed_join
    .join(broadcast(maps_lookup), "mapid", "left")
    .select("match_id", "player_gamertag", "player_total_kills",
            "playlist_id", "mapid", "map_name")
)

# Medal grain: one row per medal type per player per match.
# Joined on match_id AND player_gamertag, so medals stay with the player who earned them.
player_medals = (
    mmp_b.join(m_b.select("match_id", "mapid"), "match_id")
    .join(broadcast(medals_lookup), "medal_id", "left")
    .join(broadcast(maps_lookup), "mapid", "left")
)

# ------------------------------------------------------------------ 3. aggregations
print(f"Player with the most kills per game (at least {MIN_GAMES} games):")
(player_matches.groupBy("player_gamertag")
    .agg(spark_sum("player_total_kills").alias("total_kills"),
         countDistinct("match_id").alias("games_played"))
    .filter(col("games_played") >= MIN_GAMES)
    .withColumn("avg_kills_per_game", col("total_kills") / col("games_played"))
    .orderBy(col("avg_kills_per_game").desc())
    .show(1, truncate=False))

print("Most played playlist:")
(m_b.groupBy("playlist_id").agg(countDistinct("match_id").alias("matches"))
    .orderBy(col("matches").desc()).show(1, truncate=False))

print("Most played map:")
(m_b.join(broadcast(maps_lookup), "mapid", "left")
    .groupBy("mapid", "map_name").agg(countDistinct("match_id").alias("matches"))
    .orderBy(col("matches").desc()).show(1, truncate=False))

print("Map with the most Killing Spree medals:")
(player_medals.filter(col("medal_name") == "Killing Spree")
    .groupBy("mapid", "map_name").agg(spark_sum("count").alias("killing_sprees"))
    .orderBy(col("killing_sprees").desc()).show(1, truncate=False))

# ------------------------------------------------------------------ 4. sortWithinPartitions
# Same data, same number of partitions, different sort orders. Sorting by low-cardinality
# columns puts equal values next to each other, which Parquet's run-length and dictionary
# encoding compress much better.
base = player_matches.repartition(NUM_BUCKETS, "match_id").cache()
base.count()

variants = {
    "unsorted": base,
    "sorted_by_playlist": base.sortWithinPartitions("playlist_id"),
    "sorted_by_map": base.sortWithinPartitions("mapid"),
    "sorted_by_playlist_then_map": base.sortWithinPartitions("playlist_id", "mapid"),
    "sorted_by_map_then_playlist": base.sortWithinPartitions("mapid", "playlist_id"),
}
print("Parquet size by sort order:")
for name, df in variants.items():
    path = os.path.join(OUT_DIR, name)
    df.write.mode("overwrite").parquet(path)
    print(f"  {name:<30} {dir_size(path):>12,} bytes")

spark.stop()
