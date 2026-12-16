## Dimensional Data Modeling

#### Introduction
This project is part of the Zach Wilson Data Engineer Bootcamp. The assignment involves working with the `actor_films` dataset to construct a series of SQL queries and table definitions. This data modeling approach facilitates efficient analysis by modeling the dataset effectively.

#### Project Description
The goal of this project is to model the dataset by creating new tables, defining custom data types, and writing queries to populate these tables with data from the `actor_films` dataset. Specifically, it implements a cumulative table design to aggregate actor film histories and uses Type 2 Slowly Changing Dimensions (SCD) to track historical changes in an actor's performance quality and active status.

#### Datasets

###### actor_films Dataset
The foundational dataset for this project is `actor_films`, which contains the following fields:
* `actor`: The name of the actor.
* `actorid`: A unique identifier for each actor.
* `film`: The name of the film.
* `year`: The year the film was released.
* `votes`: The number of votes the film received.
* `rating`: The rating of the film.
* `filmid`: A unique identifier for each film.

The primary key for this dataset is (`actor_id`, `film_id`).

#### Database Design
The project schema is designed to optimize the analysis of actor history and performance quality.

###### Core Tables
**actors** - A cumulative table that aggregates an actor's films and performance metrics up to a specific year.
* `actorid`, `actor`, `films` (an array of a custom `film_stats` type), `quality_class` (an ENUM categorized as 'star', 'good', 'average', or 'bad'), `is_active`, `current_year`.

**actors_history_scd** - A Type 2 Slowly Changing Dimension table that tracks changes over time.
* `actorid`, `actor`, `quality_class`, `is_active`, `start_date`, `end_date`, `current_year`.

#### Project Files
The project is broken down into several SQL scripts addressing specific assignment tasks:

* *1.1 Dimensional Data Modeling (DDL actor table).sql*: Creates the `film_stats` type, the `quality_class` ENUM type, and the DDL for the `actors` table.

* *1.2 Dimensional Data Modeling (Cumulative table generation query).sql*: Contains the query that incrementally populates the `actors` table one year at a time using a full outer join.
  * Performs a `FULL OUTER JOIN` between the previous year’s snapshot and the current year’s `actor_films` data.
  * Appends newly released films to the existing `films` array for each actor.
  * Recomputes `quality_class` using the updated set of films, focusing on the most recent year of activity.
  * Sets `is_active` dynamically for actors with films in the current year.

* *1.3 Dimensional Data Modeling (DDL actor scd table).sql*: Creates the DDL for the `actors_history_scd` table to implement Type 2 dimension modeling.
  * Implements SCD Type 2 using `start_date` and `end_date` to bound each historical row.
  * Tracks `quality_class` and `is_active` for each actor.
  * Uses a composite primary key on `(actorid, current_year, start_date)`. Keying on `actorid` rather than the actor's name matters: six names in the dataset belong to more than one actor.
  * Ensures only one “current” row per actor (typically via a sentinel `end_date`).

* *1.4 Dimensional Data Modeling (Backfill actor history scd table).sql*: A backfill query utilizing window functions (`LAG`, `SUM`) to populate the entire `actors_history_scd` table in a single run.
  * Starts from the cumulative `actors` table across all years.
  * Uses window functions like `LAG()` to detect when `quality_class` or `is_active` changes for an actor between years.
  * Introduces a `change_indicator_flag` to mark change points.
  * Utilizes a running `SUM()` over the change indicator to group consecutive unchanged periods.
  * Collapses each stable period into a single SCD row using `MIN(year)` as `start_date` and `MAX(year)` as `end_date`.

* *1.5 Dimensional Data Modeling (Incremental load actor history scd table).sql*: An incremental query that combines the previous year's SCD data with new incoming data from the `actors` table using a custom `scd_type`.
  * Unchanged records: Extend the `end_date` of existing SCD rows where attributes remain the same.
  * Changed records: Close the existing row by setting `end_date` to the previous year and open a new row with updated `quality_class` / `is_active`.
  * New actors: Insert fresh SCD rows for actors not previously present in the history table.
  * Historical records: Carry forward prior history rows that are unaffected by the new snapshot.
  * All branches are `UNION` into a final snapshot keyed to the current processing year, preserving a complete, auditable change history.

#### How To Run the Project
1. **Create custom types and base tables**
   * Run `1.1 Dimensional Data Modeling (DDL actor table).sql` to create required types and the `actors` table.
   * Run `1.3 Dimensional Data Modeling (DDL actor scd table).sql` to create the `actors_history_scd` table.

2. **Load source data**
   * Ingest the `actor_films` dataset into a staging table (e.g., `stg_actor_films`) in PostgreSQL.

3. **Build the cumulative `actors` table**
   * Run `1.2 Dimensional Data Modeling (Cumulative table generation query).sql` for each year (or across all years, depending on implementation) to populate and update the `actors` table.

4. **Backfill SCD history (one-time)**
   * Run `1.4 Dimensional Data Modeling (Backfill actor history scd table).sql` to populate `actors_history_scd` with a complete historical view.

5. **Incremental SCD updates (ongoing)**
   * For each new year of data, run `1.5 Dimensional Data Modeling (Incremental load actor history scd table).sql` to merge new `actors` snapshots into `actors_history_scd` without rewriting the entire table.

#### Validation
Running the incremental load for 1974 on top of the 1973 backfill produces exactly the same rows as a full backfill through 1974 (zero differences in either direction), which confirms both paths implement the same SCD logic.
