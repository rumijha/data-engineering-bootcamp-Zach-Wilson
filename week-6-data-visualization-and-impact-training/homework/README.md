## Tableau Data Visualization - Halo Multiplayer Dashboards

#### Introduction
This project is part of the Zach Wilson Data Engineer Bootcamp, focusing on Data Visualization using Tableau. The assignment uses the Halo multiplayer dataset (`match_details`, `matches`, `medals`, `medals_matches_players`) to build two publicly accessible dashboards: an Executive Dashboard for high-level trends and an Exploratory Dashboard for self-service, player-level drill-downs.

#### Project Description
The project builds and publishes two interactive Tableau dashboards that analyze win patterns by side (red vs. blue) over time and player-level performance and medals. It uses Tableau relationships across four tables, table calculations, Top N filters, aliases, and cross-sheet filter actions.

#### Datasets
The workbook relates four CSV files in one data source:
*   **match_details** (151,761 rows): per-player, per-match statistics (kills, deaths, spartan rank, team side, win flag).
*   **matches** (24,025 rows): match-level metadata (map, playlist, completion date), October 2015 to September 2016.
*   **medals_matches_players** (755,229 rows): how many of each medal a player earned in a match.
*   **medals**: a reference table of medal names and classifications.

#### Data Model
Tableau relationships connect the tables at the right grain:
*   `match_details` → `matches` on `match_id`.
*   `match_details` → `medals_matches_players` on **both** `match_id` and `player_gamertag`, so each medal stays with the player who earned it.
*   `medals_matches_players` → `medals` on `medal_id`.

All player-level sheets use `player_gamertag` from `match_details`, so every match a player played counts, including matches where they earned no medal.

#### Dashboard Design

###### Executive Dashboard
*   **Top 3 Winning Sides:** wins by side, using a Top N filter (top 3 by `SUM(Did Win)`). `team_id` is the side a player was on in a match, aliased 0 = Red and 1 = Blue (2–7 are extra sides in multi-team modes). Blue won 37,458 player-matches and Red 34,722.
*   **Win Share by Side Over Time:** each side's share of wins by month (`% of Total SUM(Did Win)` over `Month(Completion Date)`).
*   **Red, Blue, and Side 3 Win Progression:** the same trend for individual sides.
*   **Overall Win Trend:** total wins across all sides by month.

###### Exploratory Dashboard
*   **Matches Won per Player:** total wins per player, sorted descending (EcZachly: 1,671 wins in 3,325 matches).
*   **Count of Medals Won:** total medals earned by medal type, `SUM(Count)` (Headshot: 649,234).
*   **Top 5 Medals Over Time:** the five most-earned medals (Top N by `SUM(Count)`) as a stacked area chart by month.
*   **Top 50 Players by Spartan Rank:** the 50 players with the highest rank reached, `MAX(Spartan Rank)` (maximum 151).
*   **Filter actions:** clicking a player or medal in any chart filters the other charts on the dashboard.

#### Corrections Made
The first version of the workbook produced several wrong numbers, found by checking the dashboards against the source data:
*   **Inflated wins (about 7x):** medals were related to the other tables by `match_id` only, so each player was credited with every win in matches where they earned a medal (EcZachly showed 12,240 wins instead of 1,671). Relating on `match_id` and `player_gamertag`, and using the player field from `match_details`, fixed it.
*   **Summed ranks:** Spartan rank is a level (maximum 151), but it was summed across matches, which measured how much someone played. The chart now uses the highest rank reached.
*   **Sides labeled as teams:** `team_id` is the side in a match, not a team, so the charts and labels now describe red vs. blue sides.
*   **Medal counts:** medal charts counted rows in the medal reference table instead of summing the medals earned. They now use `SUM(Count)`.

#### Project Files
*   *HW Tableau Workbook.twbx*: the packaged Tableau workbook (data included), with the data source, sheets, and both dashboards.
*   *Tableau Public Links*:
    *   [Executive Dashboard](https://public.tableau.com/views/HWTableauWorkbook/ExecutiveDashboard)
    *   [Exploratory Dashboard](https://public.tableau.com/views/HWTableauWorkbook/ExploratoryDashboard)

#### How To View the Project
Open the Tableau Public links above to explore the dashboards in a browser, with no install needed. To open the workbook itself, open `HW Tableau Workbook.twbx` in Tableau Desktop or the free Tableau Desktop Public Edition.
