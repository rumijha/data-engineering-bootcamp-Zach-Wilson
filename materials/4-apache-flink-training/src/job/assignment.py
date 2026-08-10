import os
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import EnvironmentSettings, DataTypes, StreamTableEnvironment
from pyflink.table.window import Session
from pyflink.table.expressions import col, lit

def create_source_kafka(t_env):
    kafka_key = os.environ.get("KAFKA_WEB_TRAFFIC_KEY", "")
    kafka_secret = os.environ.get("KAFKA_WEB_TRAFFIC_SECRET", "")
    table_name = "events"
    pattern = "yyyy-MM-dd''T''HH:mm:ss.SSS''Z''"
    source_ddl = f"""
        CREATE TABLE {table_name} (
            ip VARCHAR,
            host VARCHAR,
            event_time VARCHAR,
            event_timestamp AS TO_TIMESTAMP(event_time, '{pattern}'),
            WATERMARK FOR event_timestamp AS event_timestamp - INTERVAL '15' SECOND
        ) WITH (
            'connector' = 'kafka',
            'properties.bootstrap.servers' = '{os.environ.get('KAFKA_URL')}',
            'topic' = '{os.environ.get('KAFKA_TOPIC')}',
            'properties.group.id' = '{os.environ.get('KAFKA_GROUP')}',
            'properties.security.protocol' = 'SASL_SSL',
            'properties.sasl.mechanism' = 'PLAIN',
            'properties.sasl.jaas.config' = 'org.apache.flink.kafka.shaded.org.apache.kafka.common.security.plain.PlainLoginModule required username="{kafka_key}" password="{kafka_secret}";',
            'scan.startup.mode' = 'latest-offset',
            'format' = 'json'
        );
    """
    t_env.execute_sql(source_ddl)
    return table_name

def create_sessionized_sink_postgres(t_env):
    table_name = 'sessionized_events_by_ip_host'
    sink_ddl = f"""
        CREATE TABLE {table_name} (
            ip VARCHAR,
            host VARCHAR,
            session_start TIMESTAMP(3),
            session_end TIMESTAMP(3),
            event_count BIGINT
        ) WITH (
            'connector' = 'jdbc',
            'url' = '{os.environ.get("POSTGRES_URL")}',
            'table-name' = '{table_name}',
            'username' = '{os.environ.get("POSTGRES_USER", "postgres")}',
            'password' = '{os.environ.get("POSTGRES_PASSWORD", "postgres")}',
            'driver' = 'org.postgresql.Driver'
        );
    """
    t_env.execute_sql(sink_ddl)
    return table_name

def create_avg_events_per_session_sink_postgres(t_env):
    table_name = 'avg_events_per_session_by_host'
    sink_ddl = f"""
        CREATE TABLE {table_name} (
            host VARCHAR,
            avg_events_per_session DOUBLE
        ) WITH (
            'connector' = 'jdbc',
            'url' = '{os.environ.get("POSTGRES_URL")}',
            'table-name' = '{table_name}',
            'username' = '{os.environ.get("POSTGRES_USER", "postgres")}',
            'password' = '{os.environ.get("POSTGRES_PASSWORD", "postgres")}',
            'driver' = 'org.postgresql.Driver'
        );
    """
    t_env.execute_sql(sink_ddl)
    return table_name

def sessionize_and_aggregate():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.enable_checkpointing(10 * 1000)
    env.set_parallelism(1)

    settings = EnvironmentSettings.new_instance().in_streaming_mode().build()
    t_env = StreamTableEnvironment.create(env, environment_settings=settings)

    try:
        source_table = create_source_kafka(t_env)
        sessionized_sink = create_sessionized_sink_postgres(t_env)
        avg_events_sink = create_avg_events_per_session_sink_postgres(t_env)

        # Sessionize by ip and host with 5-min gap
        sessionized_table = t_env.from_path(source_table) \
            .window(Session.with_gap(lit(300).seconds).on(col("event_timestamp")).alias("session")) \
            .group_by(col("ip"), col("host"), col("session")) \
            .select(
                col("ip"),
                col("host"),
                col("session").start.alias("session_start"),
                col("session").end.alias("session_end"),
                col("ip").count.alias("event_count")
            )

        sessionized_table.execute_insert(sessionized_sink).wait()

        # Calculate average events per session per host, filtered hosts of interest
        hosts_to_compare = ["zachwilson.techcreator.io", "zachwilson.tech", "lulu.techcreator.io"]
        avg_events = t_env.from_path(sessionized_sink) \
            .filter(col("host").in_(hosts_to_compare)) \
            .group_by(col("host")) \
            .select(
                col("host"),
                (col("event_count").avg).alias("avg_events_per_session")
            )

        avg_events.execute_insert(avg_events_sink).wait()

    except Exception as e:
        print("Job failed:", str(e))


if __name__ == '__main__':
    sessionize_and_aggregate()
