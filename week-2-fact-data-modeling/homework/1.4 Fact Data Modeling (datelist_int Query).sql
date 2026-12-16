-- Converts each user's January activity (from the 2023-01-31 snapshot) into a 32-bit integer.
-- The leftmost bit is 2023-01-31, the next bit is 2023-01-30, and so on.
WITH snapshot AS (
    SELECT *
    FROM user_devices_cumulated
    WHERE date = DATE('2023-01-31')
),
starter AS (
    SELECT DISTINCT
           s.user_id,
           s.device_activity_datelist @> ARRAY[DATE(d.valid_date)] AS is_active,
           DATE('2023-01-31') - DATE(d.valid_date)                 AS days_since
    FROM snapshot s
    CROSS JOIN (
        SELECT generate_series(DATE('2023-01-01'), DATE('2023-01-31'), INTERVAL '1 day') AS valid_date
    ) AS d
),
bits AS (
    -- a user active on any browser that day gets the bit
    SELECT user_id,
           SUM(CASE WHEN is_active THEN POW(2, 31 - days_since) ELSE 0 END)::bigint::bit(32) AS datelist_int,
           DATE('2023-01-31') AS date
    FROM (SELECT user_id, days_since, BOOL_OR(is_active) AS is_active
          FROM starter
          GROUP BY user_id, days_since) per_day
    GROUP BY user_id
)
SELECT *,
       BIT_COUNT(datelist_int) AS num_days_active_in_month,
       BIT_COUNT(B'11111110000000000000000000000000' & datelist_int) AS num_days_active_in_last_week
FROM bits;
