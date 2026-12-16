-- Cumulative load for user_devices_cumulated: yesterday's snapshot (2023-01-30) + today's events (2023-01-31).
-- Run once per day, moving both dates forward by one, to build the month (start with yesterday = 2022-12-31).
-- TRUNCATE TABLE user_devices_cumulated;
INSERT INTO user_devices_cumulated
WITH yesterday AS (
    SELECT *
    FROM user_devices_cumulated
    WHERE date = DATE('2023-01-30')
),
today AS (
    -- one row per user and browser that was active today
    SELECT DISTINCT
           CAST(e.user_id AS TEXT) AS user_id,
           d.browser_type,
           DATE(e.event_time) AS date_active
    FROM events e
    JOIN devices d ON e.device_id = d.device_id
    WHERE e.user_id IS NOT NULL
      AND d.browser_type IS NOT NULL
      AND DATE(e.event_time) = DATE('2023-01-31')
)
SELECT
       COALESCE(t.user_id, y.user_id)           AS user_id,
       COALESCE(t.browser_type, y.browser_type) AS browser_type,
       CASE WHEN y.device_activity_datelist IS NULL THEN ARRAY[t.date_active]
            WHEN t.date_active IS NULL THEN y.device_activity_datelist
            ELSE ARRAY[t.date_active] || y.device_activity_datelist
       END                                      AS device_activity_datelist,
       DATE('2023-01-31')                       AS date
FROM yesterday y
FULL OUTER JOIN today t
       ON t.user_id = y.user_id
      AND t.browser_type = y.browser_type;
