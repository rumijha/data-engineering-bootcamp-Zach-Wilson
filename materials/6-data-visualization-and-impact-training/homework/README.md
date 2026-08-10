## Tableau Data Visualization - Halo Multiplayer Dashboards

#### Introduction
This project is part of the Zach Wilson Data Engineer Bootcamp, focusing on Data Visualization using Tableau. The assignment involves taking the Halo multiplayer dataset (`match_details`, `matches`, `medals`, `medals_matches_players`) and creating two distinct, publicly accessible dashboards: an Executive Dashboard for high-level KPIs and an Exploratory Dashboard for detailed, self-service drill-downs.

#### Project Description
In this project, I engineered and published two interactive Tableau dashboards that analyze competitive team performance and player-level medal distributions within Halo multiplayer matches. The project demonstrates proficiency in data federations (joining multiple CSVs), implementing calculated fields and table calculations, utilizing top N and quantitative range filters, and creating interactive cross-sheet action filters to drive user exploration.

#### Datasets
The project connects and joins four CSV files into a single federated data source:
*   **match_details**: Contains per-player, per-match statistics (e.g., kills, deaths, assists, spartan rank, CSR, team ID).
*   **matches**: Contains match-level metadata (e.g., map ID, playlist ID, completion date, game mode).
*   **medals_matches_players**: Logs the specific medal awards each player earned in a match.
*   **medals**: A reference table defining medal names, classifications, and difficulty levels.

#### Dashboard Design & Analytical Strategies

###### Executive Dashboard
This dashboard is designed to provide high-level, competitive performance KPIs across teams and over time.
*   **Top 3 Winning Teams:** A ranked bar chart using a Top N filter (count = 3) sorted descending by `SUM(Did Win)`.
*   **Team Win Over Time:** A line chart showing win percentage (`% of Total SUM(Did Win)`) per team, trended by `Month(Completion Date)` and filterable by team.
*   **Per-Team Win Progression:** Individual cumulative win progression charts for specific teams (Teams 0, 1, and 3), utilizing table calculations for cumulative win share over time.
*   **Matches Win per Player:** A ranked view of players by their total wins, sorted in descending order.

###### Exploratory Dashboard
This dashboard enables self-service analysis with deep interactive action filters.
*   **Medal Counts per Player:** A horizontal bar chart of total medal count per gamertag with a user-driven filter. Clicking a player here propagates as an action filter to downstream sheets.
*   **Top 5 Medals Won Across Time:** A stacked area chart showing the top 5 medal types by `% of Total COUNT(medals)` trended over `Month(Completion Date)`. It uses a Top N filter (count = 5) ordered by `COUNT(medals)` descending, with medal name driving the color encoding.
*   **Top 50 Spartan Players:** A bar chart of top players by `SUM(Spartan Rank)`, filtered to the top 50 via a quantitative range filter (`SUM(Count)` between 2000 and 43812) and sorted descending.
*   **Interactive Action Filters:** Clicking a player gamertag in any sheet dynamically filters the medal breakdown chart, enabling seamless cross-sheet exploration.

#### Project Files
The project deliverables include the Tableau Workbook file and the live published links.

*   *HW_Tableau_Workbook.twb*: The core Tableau workbook file containing the federated data source connections, calculated fields, visualizations, and both dashboards.
*   *Tableau Public Links*:
    *   [Full Workbook (All Sheets)](https://public.tableau.com/views/HWTableauWorkbook/ExecutiveDashboard?:language=en-US&:sid=&:redirect=auth&:display_count=n&:origin=viz_share_link)
    *   [Executive Dashboard](https://public.tableau.com/views/HWTableauWorkbook-ExecutiveDashboard/ExecutiveDashboard?:language=en-US&:sid=&:redirect=auth&:display_count=n&:origin=viz_share_link)
    *   [Exploratory Dashboard](https://public.tableau.com/views/HWTableauWorkbook-ExploratoryDashboard/ExploratoryDashboard?:language=en-US&:sid=&:redirect=auth&:display_count=n&:origin=viz_share_link)

#### How To View the Project
The easiest way to explore the project is to click the Tableau Public links provided in the Project Files section above. These dashboards are hosted live and can be interacted with directly in your web browser without needing to install Tableau or download the datasets.
