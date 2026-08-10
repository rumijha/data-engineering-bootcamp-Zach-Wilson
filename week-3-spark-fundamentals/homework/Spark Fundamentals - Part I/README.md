## Spark Fundamentals - Game Analytics

#### Introduction
This project is part of the Zach Wilson Data Engineer Bootcamp, focusing on Spark Fundamentals. The assignment involves building PySpark jobs to explore and analyze a Halo multiplayer dataset. The core objectives include mastering Spark performance optimization techniques such as broadcast joins, bucket partitioning, and partition-level sorting.

#### Project Description
In this project, I built a data processing pipeline using PySpark to analyze gaming data and surface key insights. The pipeline manually controls join strategies by disabling automatic broadcast joins and explicitly broadcasting small dimension tables. It uses a 16-partition bucket-style join on the `match_id` to co-locate fact records and reduce shuffle. Finally, it aggregates the data to answer specific business questions and tests Parquet file compression using `sortWithinPartitions` on low-cardinality columns.

#### Datasets
The project utilizes a Halo multiplayer dataset consisting of the following files:
* **match_details**: Contains a row for every player's performance in a match.
* **matches**: Contains a row for every match.
* **medals_matches_players**: Contains a row for every medal type a player gets in a match.
* **medals**: Contains a row for every medal type.
* **maps**: Contains mapping data for map IDs and names.

#### Spark Pipeline Architecture

###### Join Strategies
* **Broadcast Joins:** Disabled Spark's automatic broadcast join threshold (`spark.sql.autoBroadcastJoinThreshold = -1`). Explicitly broadcasted the smaller `medals` and `maps` tables to prevent expensive shuffle joins. 
* **Bucket Joins:** Implemented bucket-style joins using `repartition(16, "match_id")` for the three large fact tables (`match_details`, `matches`, `medals_matches_players`) to co-locate records and minimize cross-partition data movement.

###### Analytical Aggregations
Conducted PySpark aggregations using `groupBy` and `agg` to answer the following questions:
* Which player averages the most kills per game?
* Which playlist gets played the most?
* Which map gets played the most?
* Which map do players get the most "Killing Spree" medals on?

###### Data Compression Optimization
* Tested the efficiency of `.sortWithinPartitions` by sorting output data by low-cardinality fields (`playlist_id` and `mapid`). 
* Wrote the results to Parquet format and compared output file sizes (`os.path.getsize()`) to validate sort-based compression gains.

#### Project Files
The project is broken down into two main PySpark scripts addressing specific assignment tasks:

*   *1 Spark Fundamentals.py*: A foundational Spark job for dataset exploration and schema validation.
    *   Initializes the Spark session and loads the `matches`, `match_details`, `medals`, and `medals_matches_players` CSV datasets from the Iceberg data environment.
    *   Displays a structured preview of player performance stats from `match_details_df` (e.g., kills, deaths, assists, spartan rank).
    *   Displays match metadata from `matches_df` (e.g., playlist id, game variant, map id, match duration).
    *   Previews medal award records per player from `medals_matches_players_df`.
    *   Applies a `fillna()` operation on the `medals_df` to handle null reference fields (replacing with "None") before displaying the clean reference table.

*   *2 Spark Fundamentals.py*: A Spark job that executes the optimized joins, aggregations, and compression tests.
    *   Disables automatic broadcast joins (`spark.sql.autoBroadcastJoinThreshold = "-1"`) to take manual control of join strategies.
    *   Explicitly uses `broadcast()` on the small dimension tables (`medals_df`, `maps_df`) to avoid expensive shuffle operations.
    *   Implements bucket-style joins by applying `repartition(16, "match_id")` to the large fact tables (`match_details`, `matches`, `medals_matches_players`) to co-locate match records.
    *   Executes analytical aggregations using `groupBy` and `agg` to calculate max average kills per game, most played playlist, most played map, and the map with the most 'Killing Spree' medals.
    *   Tests data compression by applying `.sortWithinPartitions()` on low-cardinality columns (`playlist_id` and `mapid`), writes the output to Parquet format, and uses `os.path.getsize()` to compare the resulting file sizes.

#### How To Run the Project
1. Ensure the source CSV files are located in the `/home/iceberg/data/` directory.
2. Submit the PySpark scripts to your Spark cluster environment.
3. Run `1 Spark Fundamentals.py` to preview the dataset schemas and handle nulls.
4. Run `2 Spark Fundamentals.py` to execute the optimized joins, view the answers to the aggregation questions in the console, and generate the size-tested Parquet files.
