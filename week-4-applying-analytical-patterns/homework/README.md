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
*   Aggregates total points, games played, and games won across three dimensions simultaneously: `(player_name, team_id)`, `(player_name, season)`, and `(team_id)`.
*   Uses the `GROUPING()` function to dynamically tag each row with its specific `aggregation_level`.

###### Window Functions & Streak Analytics
*   **90-Game Rolling Wins:** Builds one row per team per game from the `games` table (home and visitor), then applies a rolling `SUM(did_win) OVER(PARTITION BY team_id ORDER BY game_date_est ROWS BETWEEN 89 PRECEDING AND CURRENT ROW)` to calculate wins in any 90-game window.
*   **LeBron's Consecutive Scoring:** Utilizes the gaps-and-islands technique by computing a global `ROW_NUMBER()` and a partitioned `ROW_NUMBER()`. Subtracting these generates a constant grouping ID for consecutive games where LeBron scored over 10 points.

#### Project Files
The project is broken down into several SQL scripts addressing specific assignment tasks:

*   *1.1 Applying Analytical Pattern (player growth).sql*: 
    *   Contains the DDL for the `player_tracking` table.
    *   Utilizes a `FULL OUTER JOIN` to merge prior season snapshots with current season data.
    *   Implements a 5-state `CASE` expression to classify `yearly_active_state`: 'New', 'Continued Playing', 'Returned from Retirement', 'Retired', or 'Stayed Retired'.
    *   Appends active years into an `INTEGER[]` array to maintain a full timeline of active seasons per player.

*   *1.2 Applying Analytical Pattern (grouping sets).sql*: 
    *   Deduplicates `game_details` and takes each game's season and result from the `games` table, so every game is counted once.
    *   Generates the `game_dashboard` table to summarize points, games played, and games won.
    *   Applies `GROUPING SETS` to aggregate data simultaneously across three dimensions: `(player_name, team_id)`, `(player_name, season)`, and `(team_id)`.
    *   Uses the `GROUPING()` function to dynamically assign an `aggregation_level` tag to each row.
    *   Includes lookup queries for the player with the most points for one team, the player with the most points in one season, and the team with the most wins.

*   *1.3.1 Applying Analytical Pattern (90 games win in a stretch).sql*: 
    *   Takes game winners from `home_team_wins` in the `games` table and orders each team's games by date.
    *   Applies a rolling window function (`SUM(did_win) OVER(...)` with `ROWS BETWEEN 89 PRECEDING AND CURRENT ROW`) to count wins within any 90-game stretch.
    *   Extracts the maximum 90-game win stretch for each team.

*   *1.3.2 Applying Analytical Pattern (max game win - Lebron with pts +10).sql*: 
    *   Implements the gaps-and-islands technique to find LeBron James's longest consecutive streak of scoring over 10 points, counting each game once, in date order, and only games he played.
    *   Computes two separate `ROW_NUMBER()` values (one global, one partitioned by a boolean scoring flag).
    *   Subtracts the row numbers to generate a constant grouping ID for consecutive streaks, allowing for an accurate count of maximum consecutive games.

#### How To Run the Project
1.  **State Change Tracking:** Run `1.1 Applying Analytical Pattern (player growth).sql` to incrementally build the `player_tracking` history table.
2.  **Aggregation Dashboard:** Run `1.2 Applying Analytical Pattern (grouping sets).sql` to create the aggregated `game_dashboard` table and execute the lookup queries.
3.  **Streak Analytics:** Run `1.3.1 Applying Analytical Pattern (90 games win in a stretch).sql` to analyze team win stretches, and run `1.3.2 Applying Analytical Pattern (max game win - Lebron with pts +10).sql` to calculate LeBron James's scoring streaks.

#### Results
Run on the bootcamp NBA dataset (games from January 2016 to December 2022, all game types included):

| Question | Answer |
|---|---|
| Most points for a single team | Giannis Antetokounmpo, Milwaukee Bucks: 15,556 |
| Most points in a single season | James Harden, 2018 season: 3,247 |
| Most games won | Golden State Warriors: 445 of 690 |
| Most wins in any 90-game stretch | Golden State Warriors: 77 |
| LeBron James's longest streak of 11+ point games | 134 games (Oct 2016 – Jan 2018) |
