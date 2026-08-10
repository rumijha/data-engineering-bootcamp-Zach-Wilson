WITH events_augmented AS (
    SELECT COALESCE(d.os_type, 'unknown')      AS os_type,
           COALESCE(d.device_type, 'unknown')  AS device_type,
           COALESCE(d.browser_type, 'unknown') AS browser_type,
           url,
           user_id,
           CASE
               WHEN referrer like '%linkedin%' THEN 'Linkedin'
               WHEN referrer like '%t.co%' THEN 'Twitter'
               WHEN referrer like '%google%' THEN 'Google'
               WHEN referrer like '%lnkd%' THEN 'Linkedin'
               WHEN referrer like '%instagram%' THEN 'Instagram'
               WHEN referrer like '%eczachly%' THEN 'On Site'
               WHEN referrer LIKE '%zachwilson%' THEN 'On Site'
               WHEN referrer IS NULL THEN 'Direct'
               ELSE 'Other'
               END                             as referrer,
           DATE(event_time)                    AS event_date
    FROM events e
    JOIN devices d on e.device_id = d.device_id
),
aggregated AS ( 
        SELECT url, 
    -- COALESCE(referrer, '(overall)') as referrer, 
    -- COALESCE(browser_type, '(overall)') as browser_type,
    -- COALESCE(os_type, '(overall)') as os_type,
    event_date, 
      COUNT(1) as count
    --   ,COUNT(1) as num_site_hits,
    --   COUNT(CASE WHEN url = '/signup' THEN 1 END) as num_sugnup_visit,
    --   COUNT(CASE WHEN url = '/contact' THEN 1 END) as num_contact_visit,
    --   COUNT(CASE WHEN url = '/login' THEN 1 END) as num_login_visit,
    --   CAST(COUNT(CASE WHEN url = '/signup' THEN 1 END) AS REAL)/COUNT(1) as pct_visited_signup
    FROM events_augmented
    GROUP BY  url, 
            -- GROUPING SETS((referrer, browser_type, os_type),
            --             (os_type),
            --             (browser_type),
            --     (referrer))
     , event_date
--    HAVING COUNT(1) > 100
--    ORDER BY CAST(COUNT(CASE WHEN url = '/signup' THEN 1 END) AS REAL)/COUNT(1) DESC
),
     windowed AS (
         SELECT referrer,
                url,
                event_date,
                count,
                SUM(count) OVER (
                    PARTITION BY referrer, url, DATE_TRUNC('month', event_date)
                    ORDER BY event_date
                    ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
                    ) AS monthly_cumulative_sum,
                SUM(count) OVER (
                    PARTITION BY referrer, url
                    ORDER BY event_date
                    ) AS rolling_cumulative_sum,
                SUM(count) OVER (
                    PARTITION BY referrer, url
                    ORDER BY event_date
                    ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
                    ) AS total_cumulative_sum,
                SUM(count) OVER (
                    PARTITION BY referrer, url
                    ORDER BY event_date
                    ROWS BETWEEN 6 preceding AND CURRENT ROW
                    ) AS weekly_rolling_count,
                SUM(count) OVER (
                    PARTITION BY referrer, url
                    ORDER BY event_date
                    ROWS BETWEEN 13 preceding AND 6 preceding
                    ) AS previous_weekly_rolling_count
         FROM aggregated
         ORDER BY referrer, url, event_date
     )

SELECT referrer,
       url,
       event_date,
       count,
       weekly_rolling_count,
       previous_weekly_rolling_count,
       CAST(count AS REAL) / monthly_cumulative_sum as pct_of_month,
       CAST(count AS REAL) / total_cumulative_sum   as pct_of_total
FROM windowed
WHERE total_cumulative_sum > 500
  AND referrer IS NOT NULL 