-- Create processed_events table (lab)
CREATE TABLE IF NOT EXISTS processed_events (
    ip VARCHAR,
    event_timestamp TIMESTAMP(3),
    referrer VARCHAR,
    host VARCHAR,
    url VARCHAR,
    geodata VARCHAR
);

-- Sessionization assignment (src/job/assignment.py)
-- Flink's JDBC connector does not create tables, so they must exist before the job starts.

-- One row per closed session per ip and host
CREATE TABLE IF NOT EXISTS sessionized_events_by_ip_host (
    ip VARCHAR,
    host VARCHAR,
    session_start TIMESTAMP(3),
    session_end TIMESTAMP(3),
    event_count BIGINT,
    PRIMARY KEY (ip, host, session_start)
);

-- Running average session depth per host, updated in place by the job
CREATE TABLE IF NOT EXISTS avg_events_per_session_by_host (
    host VARCHAR PRIMARY KEY,
    num_sessions BIGINT,
    avg_events_per_session DOUBLE PRECISION
);
