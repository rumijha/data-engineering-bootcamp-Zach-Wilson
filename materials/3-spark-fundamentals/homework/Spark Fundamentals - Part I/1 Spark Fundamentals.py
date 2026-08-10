from pyspark.sql import SparkSession

# Initialize Spark Session
spark = SparkSession.builder.appName("GameAnalytics").getOrCreate()

# Reading CSV files
matches_df = spark.read.option("header", "true").csv("/home/iceberg/data/matches.csv")
match_details_df = spark.read.option("header", "true").csv("/home/iceberg/data/match_details.csv")
medals_df = spark.read.option("header", "true").csv("/home/iceberg/data/medals.csv")
medals_matches_players_df = spark.read.option("header", "true").csv("/home/iceberg/data/medals_matches_players.csv")

# Display a row for every player's performance in a match
match_details_df.select(
    "match_id",
    "player_gamertag",
    "spartan_rank",
    "total_xp",
    "player_rank_on_team",
    "player_finished",
    "player_total_kills",
    "player_total_deaths",
    "player_total_assists",
    "did_win",
    "team_id"
).show()

# Display a row for every match
matches_df.select(
    "match_id",
    "mapid",
    "is_team_game",
    "playlist_id",
    "game_variant_id",
    "is_match_over",
    "completion_date",
    "match_duration",
    "game_mode",
    "map_variant_id"
).show()

# Display a row for every medal type a player gets in a match
medals_matches_players_df.select(
    "match_id",
    "player_gamertag",
    "medal_id",
    "count"
).show()

# Display a row for every medal type
medals_df.fillna({
    "name": "None",
    "description": "None",
    "classification": "None",
    "difficulty": "None",
    "sprite_uri": "None"
}).select(
    "medal_id",
    "name",
    "description",
    "classification",
    "difficulty",
    "sprite_uri"
).show()

# Stop the Spark session after execution
spark.stop()
