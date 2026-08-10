WITH starter AS (
    SELECT DISTINCT uc.user_id,
		   uc.device_activity_datelist @> ARRAY [DATE(d.valid_date)]   AS is_active,
		   (DATE('2023-01-31')::date - d.valid_date::date) AS days_since      
    FROM user_devices_cumulated uc
    CROSS JOIN
         (SELECT generate_series('2023-01-01', '2023-01-31', INTERVAL '1 day') AS valid_date) as d
),
bits AS (
    SELECT user_id,
           SUM(CASE WHEN is_active THEN POW(2, 31 - days_since)
                    ELSE 0 
			   END)::bigint::bit(32) AS datelist_int,
           DATE('2023-01-31') as date
    FROM starter
    GROUP BY user_id
)
SELECT *, 
	   BIT_COUNT(datelist_int) as num_days_active_in_last_month,
	   BIT_COUNT(CAST('11111110000000000000000000000000' AS BIT(32)) &
	   			 CAST(datelist_int AS BIT(32))
	   ) AS num_days_active_month_in_last_week   
FROM bits;