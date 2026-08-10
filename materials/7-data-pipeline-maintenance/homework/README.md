## Data Pipeline Maintenance 

#### Introduction
This project focuses on the operational and maintenance aspects of data engineering. The assignment involves defining a fair and robust ownership structure, an on-call schedule with holiday policies, and detailed runbooks for a suite of five production pipelines covering Profit, Growth, and Engagement metrics. The goal is to ensure reliable data delivery for both internal experimentation and external investor reporting while preventing single points of failure across a four-person engineering team.

#### Project Description
I designed a comprehensive operational framework for a 4-engineer team managing five distinct data pipelines. This framework distributes pipeline ownership equitably, ensuring that high-risk, investor-facing pipelines have dedicated primary and secondary owners, or in one case, a fully rotating ownership model to share the highest-visibility burden. The project includes a structured on-call rotation with explicitly defined holiday swap protocols and heightened monitoring periods during critical investor reporting windows. Additionally, I authored operational runbooks for the investor-facing pipelines, cataloging potential failure modes to enable faster incident triage.

#### Pipeline Portfolio
The framework manages the following five pipelines across three business areas:
*   **Profit:**
    *   Unit-level profit (needed for experiments)
    *   Aggregate profit (reported to investors)
*   **Growth:**
    *   Aggregate growth (reported to investors)
    *   Daily growth (needed for experiments)
*   **Engagement:**
    *   Aggregate engagement (reported to investors)

#### Operational Framework

###### Ownership Assignment
*   **Distributed Ownership:** Primary and secondary ownership is distributed across all four engineers (Alice, Bob, Carol, Dave) to ensure no single engineer is a bottleneck or single point of failure.
*   **High-Risk Pipelines:** Investor-facing pipelines (Aggregate Profit, Aggregate Growth) are assigned dedicated primary and secondary owners to guarantee accountability.
*   **Shared Burden:** The Aggregate Engagement pipeline utilizes a fully rotating ownership model, ensuring the most visible and potentially stressful operational burden is shared equally across the team.

###### On-Call Schedule & Holiday Policy
*   **Fair Rotation:** Implemented a continuous weekly 4-person rotation (Alice → Bob → Carol → Dave) with an explicit backup designated for each week.
*   **Investor Reporting Window:** During the last week of every month (investor reporting week), both the primary and secondary owners of all investor-facing pipelines are required to perform daily monitoring.
*   **Holiday Swaps:** Holiday coverage must be managed via explicit swaps with the next scheduled owner or the backup. All swaps must be tracked and documented in the shared team calendar to maintain visibility.

#### Project Files
The project deliverables consist of detailed runbooks documenting the operational procedures and risks for the investor-facing pipelines:

*   *Pipeline_Maintenance_Runbooks.md*: Contains the comprehensive runbooks for the three critical investor-facing pipelines:
    *   **Aggregate Profit Runbook**: Documents risks such as join failures under high data volume, late arriving upstream data, manual backfills skewing historical reporting, NA/divide-by-zero errors on missing inputs, and revenue mismatches against financial filings.
    *   **Aggregate Growth Runbook**: Outlines potential failures including missing account status transitions (upgrades/renewals), delayed ingestion causing reporting lags, time series gaps resulting from Kafka consumer lag or missed events, incorrect aggregation logic, and the risk of presenting stale investor KPIs at the end of the week.
    *   **Aggregate Engagement Runbook**: Details operational risks such as multi-table join OOM (Out of Memory) errors, Kafka delays/duplication, late event arrivals missed during aggregation, user-level deduplication failures, SLA breaches (>48hr window), and history drift caused by uncommunicated metric definition changes.
