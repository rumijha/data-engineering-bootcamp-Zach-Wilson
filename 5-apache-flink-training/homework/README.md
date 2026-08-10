## Real-Time Stream Processing - Web Traffic Sessionization

#### Introduction
This project is part of the Zach Wilson Data Engineer Bootcamp, focusing on Real-Time Stream Processing with Apache Flink. The assignment involves building a PyFlink streaming job that consumes live web traffic events, sessionizes them by user IP and host, and computes the average session depth (number of events per session) to compare user engagement across three specific Tech Creator domains.

#### Project Description
In this project, I engineered a real-time PyFlink streaming pipeline that ingests live web events from a Kafka topic and applies event-time processing semantics. The pipeline utilizes a 5-minute inactivity gap to define a browsing "session" for any given IP address and host combination. It operates in two stages: first, it detects and persists these sessions to a PostgreSQL database; second, it aggregates this stored session data to calculate the average number of web events per session for targeted hosts (`zachwilson.techcreator.io`, `zachwilson.tech`, `lulu.techcreator.io`).

#### Streaming Pipeline Architecture

###### Event Ingestion & Watermarking
*   **Kafka Source:** Consumes streaming JSON events from a Kafka topic over SASL/SSL authentication.
*   **Late Event Handling:** Converts raw `VARCHAR` timestamps into native `TIMESTAMP(3)` columns and applies a 15-second watermark (`event_timestamp - INTERVAL '15' SECOND`) to safely handle out-of-order or late-arriving data in the stream.

###### Session Windowing
*   **Sessionization:** Employs Flink's `Session.with_gap(lit(300).seconds)` to group consecutive events. If a user (identified by IP and host) is inactive for 5 minutes, the session is closed.
*   **Session Metrics:** Extracts the `session_start`, `session_end`, and `event_count` (total hits) for each distinct session.

###### Downstream Aggregations & Storage
*   **PostgreSQL Sinks:** Uses Flink's JDBC connector to write streaming results to PostgreSQL. 
*   **Host Comparison:** Filters the stored sessions for the three domains of interest, groups by host, and computes `AVG(event_count)` to determine which domain drives the deepest user engagement.

###### Infrastructure & Fault Tolerance
*   **State & Resilience:** Configured with a 10-second checkpointing interval (`enable_checkpointing(10_000)`) for fault tolerance.
*   **Security:** Completely externalized Kafka credentials and PostgreSQL connection strings using environment variables, ensuring the code is production-ready and deployable across different environments.

#### Project Files
The project logic is consolidated into a single PyFlink application script:

*   *session_job.py*: The core PyFlink streaming application.
    *   `create_source_kafka()`: Defines the Flink SQL DDL for the Kafka source table (`events`), injecting SASL/SSL credentials securely via environment variables and setting up the 15-second watermark.
    *   `create_sessionized_sink_postgres()`: Defines the DDL for the `sessionized_events_by_ip_host` PostgreSQL sink table to store raw session records.
    *   `create_avg_events_per_session_sink_postgres()`: Defines the DDL for the `avg_events_per_session_by_host` PostgreSQL sink table to store the final aggregated metrics.
    *   `sessionize_and_aggregate()`: The main execution function that configures the Flink environment (setting parallelism to 1 and checkpointing to 10 seconds).
    *   Applies the 5-minute session window partitioned by `ip` and `host`, counts the events, and executes the insert into the first Postgres sink.
    *   Reads back from the sessionized sink, filters for `zachwilson.techcreator.io`, `zachwilson.tech`, and `lulu.techcreator.io`, calculates the average events per session, and executes the insert into the final aggregation sink.

#### How To Run the Project
1.  **Environment Setup:** Ensure your Kafka cluster and PostgreSQL database are running.
2.  **Configure Secrets:** Export the required environment variables in your terminal (e.g., `KAFKA_WEB_TRAFFIC_KEY`, `KAFKA_WEB_TRAFFIC_SECRET`, `KAFKA_URL`, `POSTGRES_URL`, `POSTGRES_USER`, `POSTGRES_PASSWORD`).
3.  **Execute the Job:** Submit the PyFlink job to your Flink cluster (or run locally) using the command: `python session_job.py` or `flink run -m python session_job.py`.
