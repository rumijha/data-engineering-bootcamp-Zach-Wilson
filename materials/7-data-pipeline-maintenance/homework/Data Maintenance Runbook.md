# Pipeline Code Maintenance Runbook for below 5 pipelines: 
- Profit
 - Unit-level profit needed for experiments
 - Aggregate profit reported to investors
- Growth
 - Aggregate growth reported to investors
 - Daily growth needed for experiments
- Engagement 
 - Aggregate engagement reported to investors

**Objective:**  
To reliably ingest, process, and deliver key company metrics—including profit, growth, and engagement—supporting both internal analytics (experiments, KPI tracking) and external reporting (executive dashboards, investor presentations).

---

## Profit Pipeline

**Primary Owner:** Alice  
**Secondary Owner:** Bob  
**Backup Contact:** Carol

**On-Call Schedule:**  
- Owners rotate weekly: Alice (Week 1), Bob (Week 2), Carol (Week 3), Dave (Week 4).  
- If an owner is unavailable due to holiday, swap with the next scheduled owner or backup and track all swaps in the team calendar.

**Investor Reporting:**  
- Monthly metrics sent to investors by last week of month.

**Common Risks / What Can Go Wrong:**  
- Revenue/account figures may not match financial filings.  
- Export failures from financial systems.  
- Data lag or stale cache results in outdated numbers.  
- Delayed reconciliation can hold up investor reporting.

---

## Unit-Level Profit Pipeline (Experiments)

**Primary Owner:** Bob  
**Secondary Owner:** Carol  
**Backup Contact:** Dave

**On-Call Schedule:**  
- Weekly rotation: Bob → Carol → Dave → Alice.  
- Holiday coverage via swap; update shared calendar accordingly.

**Investor Reporting:**  
- Not sent directly, but experiment data affects overall profit reports.

**Common Risks / What Can Go Wrong:**  
- Delays in refresh can invalidate experiment results.  
- Unit-level logic diverges from aggregate profit, risking investor misunderstandings.  
- Unexpected account exclusion or inclusion in calculations.

---

## Aggregate Profit Pipeline (Investor-Facing)

**Primary Owner:** Carol  
**Secondary Owner:** Dave  
**Backup Contact:** Alice

**On-Call Schedule:**  
- Weekly rotation: Carol → Dave → Alice → Bob.  
- Monday morning hand-off meeting, log all swaps for holidays.

**Investor Reporting:**  
- Monthly dashboard for executives/investors.

**Common Risks / What Can Go Wrong:**  
- Join or aggregation failures, especially under high data volume.  
- Data arriving late or missing, leading to incomplete metrics.  
- Manual or periodic backfills may skew reporting.  
- NA/divide-by-zero errors if inputs are missing.

---

## Growth Pipeline

**Primary Owner:** Dave  
**Secondary Owner:** Alice  
**Backup Contact:** Bob

**On-Call Schedule:**  
- Weekly: Dave → Alice → Bob → Carol.  
- No after-hours support; all debugs handled during regular business hours.

**Investor Reporting:**  
- Weekly/monthly metrics to executives/investors.

**Common Risks / What Can Go Wrong:**  
- Time series gaps if account status changes are missed.  
- Incomplete status updates if upgrade/renewal sequence events are missing.  
- Slow data ingestion at week’s end.

---

## Aggregate Growth Pipeline (Reported to Investors)

**Primary Owner:** Dave  
**Secondary Owner:** Alice  
**Backup Contact:** Bob

**On-Call Schedule:**  
- Weekly rotation: Dave → Alice → Bob → Carol.  
- Primary and secondary cover investor-facing reports, especially on reporting week (last week of month).
- Hand-off documented in shared calendar; holidays managed by swapping on-call with next team member or backup.

**Investor Reporting:**  
- Weekly review by execs; monthly aggregate sent to investors.

**Common Risks / What Can Go Wrong:**  
- Missing account status transitions (e.g., upgrades or renewals not properly logged).
- Delayed ingestion of the latest changes causes reporting lags.
- Time series gaps due to missed events or late upstream source feeds.
- Incorrect aggregation logic can over/under-report growth statistics.
- Data not refreshed by end-of-week may result in stale investor KPIs.

---

## Daily Growth Pipeline (Needed for Experiments)

**Primary Owner:** Alice  
**Secondary Owner:** Carol  
**Backup Contact:** Dave

**On-Call Schedule:**  
- Weekly rotation: Alice → Carol → Dave → Bob.  
- Product/data engineering teams monitor during business hours.  
- Issues logged and reviewed in daily standup; no after-hours on-call.

**Investor Reporting:**  
- No direct investor reporting; feeds dashboards and data products for experimental analysis.

**Common Risks / What Can Go Wrong:**  
- Delays in source data—late or missing growth events impact experiment accuracy.
- Incomplete status changes result in missing control/test data for A/B tests.
- Rapid changes in account status not properly sequenced (e.g., double upgrades or skipped renewal steps).
- Data quality or freshness issues lead to inaccurate experiment outcomes.
- Broken pipeline logic can result in daily reporting gaps for dependent teams.

---

## Engagement Pipeline

**Primary Owner:** Alice  
**Secondary Owner:** Bob  
**Backup Contact:** Carol

**On-Call Schedule:**  
- Weekly rotation: Alice → Bob → Carol → Dave.  
- 30-minute weekly hand-off with Data/SWE team.

**Investor Reporting:**  
- Monthly engagement sent to investors.

**Common Risks / What Can Go Wrong:**  
- Kafka delays/failures or event duplication affecting clickstream completeness.  
- Late event arrivals missed during aggregation.  
- Multiple clicks from same user, skewing metrics.  
- If SLA window (>48hr) missed, reporting is incomplete.

---

## Aggregate Engagement Pipeline to Investors

**Primary Owner:** Rotates weekly among all 4 engineers  
**Secondary Owner:** Previous week’s primary  
**Backup Contact:** Engineering Manager

**On-Call Schedule:**  
- Last week of month: daily monitoring, backup on last two business days.  
- Adjust rotation for holidays; log swaps.

**Investor Reporting:**  
- Final monthly KPIs/dashboards for executives and investors.

**Common Risks / What Can Go Wrong:**  
- Multi-table joins may fail or be slow (OOM or data skew).  
- Metrics may include stale/missing upstream data.  
- Last-minute fixes/backfills can create version inconsistency.  
- Uncommunicated metric definition changes cause “history drift”.

