## Spark Fundamentals - Game Analytics

#### Introduction
This project is part of the Zach Wilson Data Engineer Bootcamp, focusing on Spark Fundamentals. It builds PySpark jobs to explore and analyze a Halo multiplayer dataset, with a focus on controlling join strategies and on how sort order affects Parquet output size.

#### Project Description
The pipeline disables automatic broadcast joins and broadcasts the two small lookup tables explicitly. The three large tables are written as bucketed tables with 16 buckets on `match_id`, so they join without a shuffle. The job then answers four questions about players, playlists, maps, and medals, and compares Parquet output sizes for different `sortWithinPartitions` orders. Each join strategy is checked against Spark's physical plan, so the job fails if Spark does not use the intended strategy.

#### Datasets
* **match_details**: a row for every player's performance in a match (151,761 rows).
* **matches**: a row for every match (24,025 rows).
* **medals_matches_players**: a row for every medal type a player earns in a match (755,229 rows).
* **medals**: a row for every medal type.
* **maps**: map IDs and names.

#### Spark Pipeline Architecture

###### Join Strategies
* **Broadcast joins:** `spark.sql.autoBroadcastJoinThreshold` is set to `-1`, and `medals` and `maps` are wrapped in `broadcast()`. The job asserts that the physical plan contains a `BroadcastHashJoin`.
* **Bucket joins:** `match_details`, `matches`, and `medals_matches_players` are written with `bucketBy(16, "match_id").sortBy("match_id").saveAsTable(...)`. Joining the bucketed tables on `match_id` needs no shuffle: the plan has 0 `Exchange` operators, compared with 2 for the same join on the unbucketed DataFrames. (`repartition(16, "match_id")` alone does not create a bucket join, because it shuffles the data at query time and nothing is stored bucketed.)
* **Correct grain:** medals are joined on `match_id` and `player_gamertag`. Joining on `match_id` alone pairs every player's stats with every other player's medals in the same match, which inflates the result from 751,134 to 6,885,858 rows.

###### Analytical Aggregations
| Question | Answer |
|---|---|
| Player with the most kills per game (at least 10 games) | Stop Shooting: 27.2 kills per game over 23 games |
| Most played playlist | `f72e0ef0-7c4a-4307-af78-8e38dac3fdba`: 9,350 matches |
| Most played map | Breakout Arena: 8,587 matches |
| Map with the most Killing Spree medals | Breakout Arena: 6,744 medals |

The kills-per-game ranking requires at least 10 games; without a minimum, the top player has a single game.

###### sortWithinPartitions Experiment
The joined player-match data (16 partitions) is written to Parquet with different sort orders, and the size of the Parquet part files is compared:

| Sort order | Size (bytes) |
|---|---|
| Unsorted | 2,788,580 |
| playlist_id | 2,747,372 |
| mapid | 2,707,772 |
| playlist_id, mapid | 2,697,531 |
| mapid, playlist_id | 2,686,684 |

Sorting by the low-cardinality columns, lowest-cardinality first (`mapid`, then `playlist_id`), gives the smallest output: 3.7% smaller than unsorted. The gain is modest here because high-cardinality columns (`match_id`, `player_gamertag`) make up most of each row.

#### Project Files
*   *1 Spark Fundamentals.py*: loads and previews the four CSV datasets and fills nulls in the medals reference table.
*   *2 Spark Fundamentals.py*: runs the broadcast and bucket joins with plan checks, the four aggregations, and the sort-order experiment.

#### How To Run the Project
1. Place the CSV files in `/home/iceberg/data/`, or set `DATA_DIR` to their folder.
2. Run `1 Spark Fundamentals.py` to preview the datasets.
3. Run `2 Spark Fundamentals.py`. It prints the join checks, the answers, and the Parquet sizes. The sort-order outputs are written next to the CSV files (`sorted_by_playlist`, `sorted_by_map`, and so on), and the bucketed tables go to Spark's warehouse folder.
