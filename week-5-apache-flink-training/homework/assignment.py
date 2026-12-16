"""
Real-time web traffic sessionization with PyFlink.

Reads web events from Kafka, groups them into sessions per (ip, host) with a
5-minute inactivity gap, and writes two results to PostgreSQL in ONE streaming job:

  1. sessionized_events_by_ip_host   - one row per closed session
  2. avg_events_per_session_by_host  - running average session depth per host,
                                       updated in place as new sessions close

Configuration comes from environment variables (see example.env).
Kafka security: set KAFKA_SECURITY_PROTOCOL=SASL_SSL for a hosted cluster
(with KAFKA_WEB_TRAFFIC_KEY / KAFKA_WEB_TRAFFIC_SECRET), or PLAINTEXT for the
local Kafka in docker-compose.local.yml.
"""
import os

from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import DataTypes, EnvironmentSettings, StreamTableEnvironment
from pyflink.table.expressions import col, lit
from pyflink.table.window import Session

SESSION_GAP_SECONDS = 5 * 60
WATERMARK_DELAY = "INTERVAL '15' SECOND"
EVENT_TIME_PATTERN = "yyyy-MM-dd''T''HH:mm:ss.SSS''Z''"

SESSIONS_TABLE = "sessionized_events_by_ip_host"
AVERAGES_TABLE = "avg_events_per_session_by_host"


def kafka_security_options():
    """SASL options for a hosted cluster; nothing extra for a local PLAINTEXT broker."""
    protocol = os.environ.get("KAFKA_SECURITY_PROTOCOL", "SASL_SSL")
    if protocol != "SASL_SSL":
        return f"'properties.security.protocol' = '{protocol}',"
    key = os.environ.get("KAFKA_WEB_TRAFFIC_KEY", "")
    secret = os.environ.get("KAFKA_WEB_TRAFFIC_SECRET", "")
    return f"""
        'properties.security.protocol' = 'SASL_SSL',
        'properties.sasl.mechanism' = 'PLAIN',
        'properties.sasl.jaas.config' = 'org.apache.flink.kafka.shaded.org.apache.kafka.common.security.plain.PlainLoginModule required username="{key}" password="{secret}";',
    """


def create_source_kafka(t_env):
    table_name = "events"
    t_env.execute_sql(f"""
        CREATE TABLE {table_name} (
            ip VARCHAR,
            host VARCHAR,
            event_time VARCHAR,
            event_timestamp AS TO_TIMESTAMP(event_time, '{EVENT_TIME_PATTERN}'),
            WATERMARK FOR event_timestamp AS event_timestamp - {WATERMARK_DELAY}
        ) WITH (
            'connector' = 'kafka',
            'properties.bootstrap.servers' = '{os.environ.get("KAFKA_URL")}',
            'topic' = '{os.environ.get("KAFKA_TOPIC")}',
            'properties.group.id' = '{os.environ.get("KAFKA_GROUP", "web-events-sessionizer")}',
            {kafka_security_options()}
            'scan.startup.mode' = '{os.environ.get("KAFKA_STARTUP_MODE", "latest-offset")}',
            'format' = 'json'
        )
    """)
    return table_name


def jdbc_options(table_name):
    return f"""
        'connector' = 'jdbc',
        'url' = '{os.environ.get("POSTGRES_URL")}',
        'table-name' = '{table_name}',
        'username' = '{os.environ.get("POSTGRES_USER", "postgres")}',
        'password' = '{os.environ.get("POSTGRES_PASSWORD", "postgres")}',
        'driver' = 'org.postgresql.Driver'
    """


def create_sessionized_sink_postgres(t_env):
    # The primary key makes writes idempotent: if the job restarts from a checkpoint and
    # re-emits a session, the existing row is updated instead of duplicated.
    t_env.execute_sql(f"""
        CREATE TABLE {SESSIONS_TABLE} (
            ip VARCHAR,
            host VARCHAR,
            session_start TIMESTAMP(3),
            session_end TIMESTAMP(3),
            event_count BIGINT,
            PRIMARY KEY (ip, host, session_start) NOT ENFORCED
        ) WITH ({jdbc_options(SESSIONS_TABLE)})
    """)
    return SESSIONS_TABLE


def create_avg_events_per_session_sink_postgres(t_env):
    # The average changes every time a session closes, so the sink needs a key to
    # update each host's row in place (upsert) instead of appending new rows.
    t_env.execute_sql(f"""
        CREATE TABLE {AVERAGES_TABLE} (
            host VARCHAR,
            num_sessions BIGINT,
            avg_events_per_session DOUBLE,
            PRIMARY KEY (host) NOT ENFORCED
        ) WITH ({jdbc_options(AVERAGES_TABLE)})
    """)
    return AVERAGES_TABLE


def sessionize(t_env, source_table):
    """One row per session: events from the same ip and host with no gap longer than 5 minutes."""
    return (
        t_env.from_path(source_table)
        .window(Session.with_gap(lit(SESSION_GAP_SECONDS).seconds)
                .on(col("event_timestamp")).alias("session"))
        .group_by(col("ip"), col("host"), col("session"))
        .select(
            col("ip"),
            col("host"),
            col("session").start.alias("session_start"),
            col("session").end.alias("session_end"),
            col("ip").count.alias("event_count"),
        )
    )


def average_events_per_session(sessions):
    """Running average session depth for every host, computed from the session stream."""
    return (
        sessions
        .group_by(col("host"))
        .select(
            col("host"),
            col("event_count").count.alias("num_sessions"),
            col("event_count").cast(DataTypes.DOUBLE()).avg.alias("avg_events_per_session"),
        )
    )


def sessionize_and_aggregate():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.enable_checkpointing(10 * 1000)
    env.set_parallelism(1)

    settings = EnvironmentSettings.new_instance().in_streaming_mode().build()
    t_env = StreamTableEnvironment.create(env, environment_settings=settings)

    source_table = create_source_kafka(t_env)
    sessions_sink = create_sessionized_sink_postgres(t_env)
    averages_sink = create_avg_events_per_session_sink_postgres(t_env)

    sessions = sessionize(t_env, source_table)

    # Both inserts run in a single streaming job. Calling .wait() on the first insert
    # alone would block forever, because a Kafka stream never ends.
    statements = t_env.create_statement_set()
    statements.add_insert(sessions_sink, sessions)
    statements.add_insert(averages_sink, average_events_per_session(sessions))
    statements.execute().wait()


if __name__ == "__main__":
    sessionize_and_aggregate()
