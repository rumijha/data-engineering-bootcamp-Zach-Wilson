-- TRUNCATE TABLE user_devices_cumulated;
WITH yesterday AS (
    SELECT * 
	FROM user_devices_cumulated
    WHERE date = '2023-01-30'
),
unique_records AS (
	SELECT DISTINCT user_id,
			browser_type,
			DATE(event_time) as event_time
    FROM events e 
	LEFT JOIN devices d ON e.device_id = d.device_id
	WHERE user_id IS NOT NULL 
			AND browser_type IS NOT NULL
),
today AS (
     SELECT 
	 		DISTINCT CAST(user_id AS TEXT) AS user_id,
	 		browser_type,
			ARRAY_AGG(DATE(event_time)) AS dates_active,
            COUNT(1) AS num_events 
     FROM unique_records
     WHERE DATE(event_time) = '2023-01-31'
     GROUP BY user_id, browser_type, DATE(event_time)
)	

INSERT INTO user_devices_cumulated
SELECT DISTINCT
       COALESCE(t.user_id, y.user_id) AS user_id,
	   COALESCE(t.browser_type, y.browser_type) AS browser_type,
	   CASE WHEN y.date_active IS NULL THEN ARRAY[t.dates_active]
	   		WHEN t.dates_active IS NULL THEN y.date_active
			ELSE ARRAY[t.dates_active] || y.date_active
		END AS device_activity_datelist,
		COALESCE((t.dates_active)[1],(y.date + INTERVAL '1 day')::date) AS date
FROM yesterday y
FULL OUTER JOIN today t ON t.user_id = y.user_id AND t.browser_type = y.browser_type;