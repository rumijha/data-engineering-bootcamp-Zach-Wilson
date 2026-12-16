-- Daily load: adds 2023-01-10 activity to each host's January datelist. Run once per day.
-- TRUNCATE TABLE hosts_cumulated;
INSERT INTO hosts_cumulated
WITH yesterday_array AS (
    SELECT *
    FROM hosts_cumulated A
    WHERE month_start = DATE('2023-01-01')
),
daily_aggregate AS (
    SELECT 
        host,
		ARRAY_AGG(DISTINCT DATE(event_time)) AS new_dates,
        DATE(event_time) AS date,
		COUNT(1) as num_site_hits
    FROM events
    WHERE DATE(event_time) = DATE('2023-01-10')
    GROUP BY host, DATE(event_time)
)
SELECT 
    COALESCE( da.host, ya.host) AS host,
    COALESCE(ya.month_start, DATE_TRUNC('month', da.date)) AS month_start,
    'site_hits' AS metric_name,
	CASE WHEN ya.host_activity_datelist IS NULL THEN da.new_dates
	   		WHEN da.new_dates IS NULL THEN ya.host_activity_datelist
			ELSE ARRAY(
            SELECT DISTINCT d
            FROM unnest(ya.host_activity_datelist || da.new_dates) d
			ORDER BY d DESC
         )
		END AS host_activity_datelist
FROM daily_aggregate da
FULL OUTER JOIN yesterday_array ya ON da.host = ya.host
ON CONFLICT (host, month_start, metric_name)
DO 
UPDATE SET host_activity_datelist = EXCLUDED.host_activity_datelist;