-- number of users who signed up after reaching the login page
WITH deduped_events AS (
    SELECT
        url, host, user_id, event_time
    FROM events
    WHERE user_id IS NOT NULL
        AND url IN ('/signnup', '/api/v1/users')
    GROUP BY 1,2,3,4
),
-- clean_events AS (
--     SELECT *, DATE(event_time) as event_date 
--     FROM deduped_events
--     WHERE user_id IS NOT NULL
--     ORDER BY user_id, event_time
--  ),
selfjoined AS (
    SELECT ce1.user_id,
                ce1.event_time,
                ce2.event_time,
                ce1.url,
                ce2.url as destination_url
    FROM deduped_events ce1
    JOIN deduped_events ce2 ON ce2.user_id = ce1.user_id
                           AND ce2.event_date = ce1.event_date
                           AND ce2.event_time > ce1.event_time 
    WHERE ce1.url = '/signnup'
    -- GROUP BY 1, 2,3
     ),
userlevel AS (
    SELECT user_id,
            url,
            COUNT(1) as num_of_hits,
            SUM(CASE WHEN destination_url = '/api/v1/user' THEN 1 ELSE 0 END) as converted
    FROM selfjoined 
    FROM converted
    GROUP BY user_id
)

SELECT url, 
        SUM(num_of_hits) as num_hits, 
        SUM(converted) as num_converted,
        CAST(SUM(converted) AS REAL)/SUM(num_of_hits) as pct_converted
FROM userlevel
GROUP BY 1
HAVING SUM(num_of_hits) > 500
