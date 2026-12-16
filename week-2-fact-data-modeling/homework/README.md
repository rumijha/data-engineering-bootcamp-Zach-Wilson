## Fact Data Modeling 

#### Introduction
This project is part of the Zach Wilson Data Engineer Bootcamp, focusing on Fact Data Modeling. The assignment utilizes the `devices`, `events`, and `game_details` datasets to build a robust fact modeling pipeline in PostgreSQL. The core objectives are handling data deduplication, tracking cumulative user activity, implementing bitwise date encoding for efficient querying, and creating compressed reduced fact tables.

#### Project Description
In this project, I built a full fact modeling pipeline that addresses various data engineering challenges:
1.  **Fact Table Deduplication:** Created a clean `fact_game_details` table by deduplicating raw NBA game records.
2.  **Cumulative User Activity Tracking:** Designed tables and queries to track the active dates of users based on their browser types, accumulating this data over time.
3.  **Bitwise Date Encoding:** Converted arrays of active dates into 32-bit integers, allowing for highly efficient activity-window queries (e.g., "active in the last week") using bitwise operations.
4.  **Host-Level Activity Aggregation:** Tracked the specific dates hosts experienced activity using cumulative arrays.
5.  **Monthly Reduced Fact Tables:** Engineered a compressed table that stores a full month of per-host daily traffic (hit counts and unique visitors) as integer arrays.

#### Datasets

###### game_details Dataset
Used for the deduplication exercise. Contains raw, potentially duplicated details about player performances in specific games.

###### devices and events Datasets
Used for the cumulative and reduced fact modeling exercises.
*   **devices:** Contains information about device IDs and browser types.
*   **events:** Contains user interaction logs, including `user_id`, `device_id`, `event_time`, and the `host` they interacted with.

#### Database Design

###### Fact Table
**fact_game_details** - Deduplicated fact table for game details.
*   Contains prefixed dimension (`dim_`) and measure (`m_`) columns.
*   Features derived boolean flags for player statuses (DNP, DND, NWT).

###### Cumulative Dimension Tables
**user_devices_cumulated** - Tracks active dates per user per browser type.
*   `user_id`, `browser_type`, `date`, `device_activity_datelist` (an array of active dates).

**hosts_cumulated** - Tracks the dates each host experienced activity.
*   `host`, `month_start`, `metric_name`, `host_activity_datelist`.

###### Reduced Fact Table
**host_activity_reduced** - A monthly compressed table storing daily aggregate metrics.
*   `month`, `host`, `hit_array` (array of daily total hits), `unique_visitors` (array of daily unique user counts).

#### Project Files
The project is broken down into several SQL scripts addressing specific assignment tasks:

*   *1_deduplicate_game_details.sql*: A query to deduplicate `game_details` using `ROW_NUMBER()` window functions and insert the clean data into the `fact_game_details` table.
    *   Uses `ROW_NUMBER() OVER (PARTITION BY game_id, team_id, player_id)` to isolate the first occurrence and eliminate duplicates.
    *   Joins `game_details` with the `games` table to bring in `game_date_est`.
    *   Derives boolean flags (`dim_did_not_play`, `dim_did_not_dress`, `dim_not_with_team`) using `POSITION()` string matching on the comment field.
    *   Parses minutes played from 'MM:SS' format using `SPLIT_PART()` and converts it to a decimal (`REAL`) value.

*   *2_user_devices_cumulated_ddl.sql*: Creates the DDL for the `user_devices_cumulated` table.
    *   Creates the table with a composite primary key on `(user_id, browser_type, date)`.
    *   Defines `device_activity_datelist` as a `DATE[]` array to accumulate active dates per user and browser.

*   *3_user_devices_cumulative_query.sql*: A cumulative query joining `events` and `devices` that incrementally generates the `device_activity_datelist`.
    *   Joins `events` and `devices` tables to resolve `browser_type` and deduplicates records at the daily event level using `DISTINCT`.
    *   Performs a `FULL OUTER JOIN` between the previous day's snapshot and the current day's events.
    *   Prepends today's date to each user's `device_activity_datelist` array with array concatenation (`||`), carrying inactive users forward unchanged.

*   *4_datelist_int_generation.sql*: Converts the month-end snapshot of `device_activity_datelist` into a `datelist_int` using bit-position arithmetic, enabling O(1) bitwise operations like `BIT_COUNT()`. A user active on any browser on a given day gets that day's bit.
    *   Maps each day's activity to a bit position using `POW(2, 31 - days_since)` and casts it to a 32-bit integer (`BIT(32)`).
    *   Utilizes `BIT_COUNT()` to efficiently count the total number of active days in a month.
    *   Applies a bitwise AND mask (`& '111111100000...'`) to isolate and count active days specifically within the last week.

*   *5_hosts_cumulated_ddl.sql*: Creates the DDL for the `hosts_cumulated` table.
    *   Creates the table with a primary key on `(host, month_start, metric_name)`.
    *   Defines `host_activity_datelist` as a `DATE[]` array to track the specific dates each host experiences activity.

*   *6_hosts_cumulated_incremental.sql*: The incremental query using an `ON CONFLICT DO UPDATE` upsert pattern to generate the `host_activity_datelist`.
    *   Aggregates daily events to identify distinct new dates for each host.
    *   Uses a `FULL OUTER JOIN` to merge today's activity with the existing cumulative arrays from the previous day.
    *   Applies `UNNEST` and `DISTINCT` to ensure no duplicate dates are stored within the array.
    *   Utilizes an `ON CONFLICT DO UPDATE` upsert pattern to handle re-runs safely.

*   *7_host_activity_reduced_ddl.sql*: Creates the DDL for the monthly reduced fact table, `host_activity_reduced`.
    *   Creates the table with a composite primary key on `(month, host)`.
    *   Defines `hit_array` (`INT[]`) and `unique_visitors` (`NUMERIC[]`) arrays to compress a full month of per-host daily traffic metrics.

*   *8_host_activity_reduced_incremental.sql*: An incremental query that loads daily `hit_array` and `unique_visitors` data into `host_activity_reduced` day-by-day, handling array padding for mid-month.
    *   Calculates daily aggregate metrics, including `COUNT(1)` for total hits and `COUNT(DISTINCT user_id)` for unique visitors.
    *   Appends the new daily metrics to the existing `hit_array` and `unique_visitors` arrays.
    *   Uses `ARRAY_FILL(0, ...)` to pad leading zeros for days earlier in the month if a host appears mid-month for the first time.
    *   Employs an `ON CONFLICT DO UPDATE` clause to seamlessly upsert the newly expanded arrays back into the table.

#### How To Run the Project
1.  **Fact Table Deduplication:** Run `1_deduplicate_game_details.sql` to create and populate the deduplicated game facts.
2.  **Cumulative User Activity:** Run `2_user_devices_cumulated_ddl.sql` followed by `3_user_devices_cumulative_query.sql` to build the user/browser date arrays.
3.  **Bitwise Analytics:** Run `4_datelist_int_generation.sql` to see how array dates are converted to 32-bit integers for efficient querying.
4.  **Cumulative Host Activity:** Run `5_hosts_cumulated_ddl.sql` followed by `6_hosts_cumulated_incremental.sql` to track active host dates.
5.  **Reduced Fact Tables:** Run `7_host_activity_reduced_ddl.sql` and `8_host_activity_reduced_incremental.sql` to build and incrementally load the compressed monthly traffic arrays.
