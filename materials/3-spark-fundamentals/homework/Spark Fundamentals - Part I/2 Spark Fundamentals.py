from pyspark.sql import SparkSession
import os
from pyspark.sql.functions import broadcast
from pyspark.sql.functions import col, sum as spark_sum, count, expr


# Initialize Spark Session
spark = SparkSession.builder.appName("GameAnalytics").getOrCreate()


# Reading all the files
matches_df = spark.read.option("header", "true").csv("/home/iceberg/data/matches.csv")
match_details_df = spark.read.option("header", "true").csv("/home/iceberg/data/match_details.csv")
medals_df = spark.read.option("header", "true").csv("/home/iceberg/data/medals.csv")
medals_matches_players_df = spark.read.option("header", "true").csv("/home/iceberg/data/medals_matches_players.csv")
maps_df = spark.read.option("header", "true").csv("/home/iceberg/data/maps.csv")


# Disable automatic broadcast joins
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")


# Explicitly broadcast medals and maps
broadcast_medals_df = broadcast(medals_df)
broadcast_maps_df = broadcast(maps_df)

# Join broadcast medals and maps
broadcast_join_df = (
    match_details_df
    .join(matches_df, match_details_df.match_id == matches_df.match_id, "inner")
    # Join with broadcasted maps
    .join(broadcast_maps_df, matches_df.mapid == broadcast_maps_df.mapid, "left")
    # Join with medal_matches_player
    .join(medals_matches_players_df,
          (match_details_df.match_id == medals_matches_players_df.match_id) &
          (match_details_df.player_gamertag == medals_matches_players_df.player_gamertag),
          "left")
    # Join with broadcasted medals
    .join(broadcast_medals_df, medals_matches_players_df.medal_id == broadcast_medals_df.medal_id, "left")
)
# Show the result
broadcast_join_df.show(5)


# Bucket match_details, matches, and medal_matches_players on match_id with 16 buckets
match_details_bucketed = match_details_df.repartition(16, "match_id")
matches_bucketed = matches_df.repartition(16, "match_id")
medals_matches_players_bucketed = medals_matches_players_df.repartition(16, "match_id")

# Join match_details, matches, and medal_matches_players on match_id
bucketed_join_df = (
    match_details_bucketed
    .join(matches_bucketed, "match_id")
    .join(medals_matches_players_bucketed, "match_id")
)
# Show the result
bucketed_join_df.show(5)


#### Aggregate code


# Which player averages the most kills per game?
# 1. Calculate total kills and total games played per player
player_stats_df = (
    match_details_df
    .groupBy("player_gamertag")
    .agg(
        spark_sum("player_total_kills").alias("total_kills"),
        count("match_id").alias("games_played")
    )
)
# 2. Calculate average kills per game for each player
player_avg_kills_df = player_stats_df.withColumn(
    "average_kills_per_game",
    col("total_kills") / col("games_played")
)
# 3. Find the player with the highest average kills per game
highest_kills_player = player_avg_kills_df.orderBy(col("average_kills_per_game").desc()).limit(1)
# Show the result
highest_kills_player.show()


# Which playlist gets played the most?
# 1. Group by playlist_id and count matches
playlist_counts_df = (
    matches_df
    .groupBy("playlist_id")
    .agg(count("match_id").alias("match_count"))
)
# 2. Order by match count descending to get the most played playlist at the top
most_played_playlist = playlist_counts_df.orderBy(col("match_count").desc()).limit(1)
# 3. Show the result
most_played_playlist.show()


# Which map gets played the most?
# 1. Group by mapid and count matches
map_play_counts_df = matches_df.groupBy("mapid").agg(count("match_id").alias("match_count"))
# 2. Order by count descending to get the most played map at the top
most_played_map = map_play_counts_df.orderBy(col("match_count").desc()).limit(1)
# 3. Show the result
most_played_map.show()


# Which map do players get the most Killing Spree medals on?
# 1. Filter medals to get "Killing Spree"
killing_spree_medal = broadcast_medals_df.filter(col("name") == "Killing Spree").select("medal_id")
# 2. Join medal_matches_players with filtered Killing Spree medal
killing_spree_occurrences = medals_matches_players_bucketed.join(
    killing_spree_medal, "medal_id"
).select("match_id", "player_gamertag")
# 3. Join with matches to get mapid for each killing spree instance
killing_spree_with_map = killing_spree_occurrences.join(
    matches_bucketed.select("match_id", "mapid"), "match_id"
)
# 4. Group by mapid and count number of killing sprees on each map
map_killing_spree_counts = killing_spree_with_map.groupBy("mapid").agg(
    count("*").alias("killing_spree_count")
)
# 5. Join with broadcast_maps_df to get map names
map_killing_spree_with_name = map_killing_spree_counts.join(
    broadcast_maps_df.select("mapid", "name"), "mapid"
)
# 6. Order by count descending to get the map with the most killing sprees
most_killing_spree_map = map_killing_spree_with_name.orderBy(
    col("killing_spree_count").desc()).limit(1)
# 7. Show the result
most_killing_spree_map.show()


# Try different `.sortWithinPartitions` to see which has the smallest data size
# using playlist_counts_df and map_play_counts_df from above

# 1. Sort within partitions by playlist_id
sorted_by_playlist = playlist_counts_df.sortWithinPartitions("playlist_id")
sorted_by_playlist.write.mode("overwrite").parquet("/home/iceberg/data/sorted_by_playlist")

# 2. Sort within partitions by mapid
sorted_by_map = map_play_counts_df.sortWithinPartitions("mapid")
sorted_by_map.write.mode("overwrite").parquet("/home/iceberg/data/sorted_by_map")


# Printing File size
file_path_playlist = "/home/iceberg/data/sorted_by_playlist"
playlist_file_size_bytes = os.path.getsize(file_path_playlist)
print(f"Playlist File size: {playlist_file_size_bytes} bytes")

file_path_map = "/home/iceberg/data/sorted_by_map"
map_file_size_bytes = os.path.getsize(file_path_map)
print(f"Map File size: {map_file_size_bytes} bytes")

# Stop Spark session at the end
spark.stop()
