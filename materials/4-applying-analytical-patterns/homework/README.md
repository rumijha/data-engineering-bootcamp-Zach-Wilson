## Applying Analytical Patterns - NBA Data Analysis

#### Introduction
This project is part of the Zach Wilson Data Engineer Bootcamp, focusing on applying advanced SQL analytical patterns. The assignment involves utilizing `game_details` and `player_seasons` datasets to track player career state changes, perform multi-dimensional aggregations using `GROUPING SETS`, and execute complex streak/window analytics using the gaps-and-islands technique.

#### Project Description
In this project, I built an analytical SQL pipeline to derive insights from NBA data using three core analytical patterns:
1.  **State Change Tracking:** Designed a cumulative query to track player transitions (e.g., entering the league, retiring, returning from retirement) on a year-over-year basis.
2.  **Multi-Dimensional Aggregation:** Used `GROUPING SETS` to aggregate game data across three distinct grain levels in a single query pass, feeding into a consolidated dashboard table.
3.  **Window Functions & Gaps-and-Islands:** Applied rolling window frames (`ROWS BETWEEN 89 PRECEDING...`) and the gaps-and-islands pattern to compute rolling win streaks and consecutive scoring records.

#### Datasets
The project utilizes datasets from the Week 1 environment:
*   **player_seasons**: Contains a row for every player's activity in a given season.
*   **game_details**: Contains detailed performance metrics (like points scored) per player, per team, per game.

#### Database Design & Analytical Strategies

###### Player Career State Change Tracking
**player_tracking** - Accumulates career states year over year.
*   Utilizes a `FULL OUTER JOIN` to merge prior season snapshots with current season data.
*   Implements a 5-state `CASE` expression to classify `yearly_active_state`: 'New', 'Continued Playing', 'Returned from Retirement', 'Retired', or 'Stayed Retired'.
*   Appends active years into an `INTEGER[]` array to maintain a full timeline of active seasons.

###### Multi-Dimensional Aggregation Dashboard
**game_dashboard** - A summarized table populated using `GROUPING SETS`.
*   Aggregates total points and games played across three dimensions simultaneously: `(player_name, team_id)`, `(player_name, season)`, and `(team_id)`.
*   Uses the `GROUPING()` function to dynamically tag each row with its specific `aggregation_level`.

###### Window Functions & Streak Analytics
*   **90-Game Rolling Wins:** Employs `MAX() OVER(PARTITION BY game_id)` to identify game winners, then applies a rolling `SUM(did_win) OVER(PARTITION BY team_id ORDER BY game_id ROWS BETWEEN 89 PRECEDING AND CURRENT ROW)` to calculate wins in any 90-game window.
*   **LeBron's Consecutive Scoring:** Utilizes the gaps-and-islands technique by computing a global `ROW_NUMBER()` and a partitioned `ROW_NUMBER()`. Subtracting these generates a constant grouping ID for consecutive games where LeBron scored over 10 points.

#### Project Files
The project is broken down into several SQL scripts addressing specific assignment tasks:

*   *1.1 Applying Analytical Pattern (player growth).sql*: 
    *   Contains the DDL for the `player_tracking` table.
    *   Utilizes a `FULL OUTER JOIN` to merge prior season snapshots with current season data.
    *   Implements a 5-state `CASE` expression to classify `yearly_active_state`: 'New', 'Continued Playing', 'Returned from Retirement', 'Retired', or 'Stayed Retired'.
    *   Appends active years into an `INTEGER[]` array to maintain a full timeline of active seasons per player.

*   *1.2 Applying Analytical Pattern (grouping sets).sql*: 
    *   Generates the `game_dashboard` table to summarize points and games played.
    *   Applies `GROUPING SETS` to aggregate data simultaneously across three dimensions: `(player_name, team_id)`, `(player_name, season)`, and `(team_id)`.
    *   Uses the `GROUPING()` function to dynamically assign an `aggregation_level` tag to each row.
    *   Includes analytical lookup queries to find the top scorer per team, top scorer per season, and highest-scoring team overall.

*   *1.3.1 Applying Analytical Pattern (90 games win in a stretch).sql*: 
    *   Determines game winners by comparing team points using `MAX() OVER(PARTITION BY game_id)`.
    *   Applies a rolling window function (`SUM(did_win) OVER(...)` with `ROWS BETWEEN 89 PRECEDING AND CURRENT ROW`) to count wins within any 90-game stretch.
    *   Extracts the maximum 90-game win stretch for each team.

*   *1.3.2 Applying Analytical Pattern (max game win - Lebron with pts +10).sql*: 
    *   Implements the gaps-and-islands technique to find LeBron James's longest consecutive streak of scoring over 10 points.
    *   Computes two separate `ROW_NUMBER()` values (one global, one partitioned by a boolean scoring flag).
    *   Subtracts the row numbers to generate a constant grouping ID for consecutive streaks, allowing for an accurate count of maximum consecutive games.

#### How To Run the Project
1.  **State Change Tracking:** Run `1.1 Applying Analytical Pattern (player growth).sql` to incrementally build the `player_tracking` history table.
2.  **Aggregation Dashboard:** Run `1.2 Applying Analytical Pattern (grouping sets).sql` to create the aggregated `game_dashboard` table and execute the lookup queries.
3.  **Streak Analytics:** Run `1.3.1 Applying Analytical Pattern (90 games win in a stretch).sql` to analyze team win stretches, and run `1.3.2 Applying Analytical Pattern (max game win - Lebron with pts +10).sql` to calculate LeBron James's scoring streaks.
