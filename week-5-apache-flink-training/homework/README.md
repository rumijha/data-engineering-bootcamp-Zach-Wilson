## Real-Time Stream Processing - Web Traffic Sessionization

#### Introduction
This project is part of the Zach Wilson Data Engineer Bootcamp, focusing on real-time stream processing with Apache Flink. It builds a PyFlink streaming job that reads web traffic events from Kafka, groups them into sessions per IP address and host, and compares average session depth (events per session) across three sites: `zachwilson.techcreator.io`, `zachwilson.tech`, and `lulu.techcreator.io`.

#### Project Description
The job reads JSON events from a Kafka topic using event time, with a 15-second watermark for late events. It groups events from the same IP and host into a session until there is a 5-minute gap with no activity. A single streaming job then writes two results to PostgreSQL:
1. `sessionized_events_by_ip_host`: one row per closed session (start, end, number of events).
2. `avg_events_per_session_by_host`: the number of sessions and the average events per session for each host, updated in place as new sessions close.

The project also includes a local setup (Kafka, Postgres, and a producer of simulated traffic in Docker) so the job can run without the bootcamp's Kafka cluster, and a test suite that checks the session logic against known answers.

#### Streaming Pipeline Architecture

###### Event Ingestion and Watermarking
* **Kafka source:** reads JSON events. Security is configurable: `SASL_SSL` with credentials for the hosted bootcamp cluster, or `PLAINTEXT` for the local Kafka.
* **Event time:** the `event_time` string is parsed into a `TIMESTAMP(3)` column with a watermark of `event_timestamp - INTERVAL '15' SECOND`, so events up to 15 seconds out of order are still counted.

###### Session Windowing
* **Sessions:** `Session.with_gap(lit(300).seconds)` groups events per `(ip, host)`; a session closes after 5 minutes with no events.
* **Session metrics:** `session_start`, `session_end`, and `event_count` for each session.

###### Two Results in One Job
* Both inserts are added to one statement set and run as one streaming job. (An earlier version called `.wait()` on the first insert, which never returns on an endless Kafka stream, so the second step never ran.)
* The per-host average is computed from the session stream itself and changes every time a session closes. The Postgres table has `host` as its primary key, so Flink updates each host's row in place.
* The sessions table has a primary key on `(ip, host, session_start)`, so a session replayed after a restart overwrites its row instead of creating a duplicate.

###### Fault Tolerance and Configuration
* Checkpointing every 10 seconds.
* All connection settings and credentials come from environment variables (`flink-env.env`, which is git-ignored; see `example.env`).
* Errors are no longer caught and printed: a failing job now fails visibly.

#### Results on Simulated Traffic
The bootcamp's Kafka cluster is not available after the course, so the local producer (`producer/produce_events.py`) generates 3 hours of traffic: 3,656 events in 707 sessions, sent in event-time order with up to 10 seconds of jitter. Because the producer creates the sessions on purpose, it also knows the correct answer.

| Host | Sessions | Avg events per session |
|---|---|---|
| zachwilson.techcreator.io | 245 | 7.72 |
| lulu.techcreator.io | 158 | 5.25 |
| zachwilson.tech | 304 | 3.07 |

The job's output matches the producer's ground truth exactly: every one of the 707 sessions, with the same start time and event count, and the same per-host averages.

#### Tests
`src/tests/test_assignment.py` runs the job's own session and averaging functions on small inputs with a bounded JSON source that has the same schema and watermark as the Kafka table:
* Events less than 5 minutes apart form one session; a 6-minute gap starts a new one.
* Sessions are separate per IP and per host.
* An event arriving 10 seconds out of order is still counted.
* Per-host averages are correct.
* All 707 simulated sessions match the producer's ground truth.

#### Project Files
* `src/job/assignment.py`: the PyFlink streaming job (the Makefile runs this copy; `homework/assignment.py` is the same file, kept with the assignment).
* `src/tests/test_assignment.py`: the test suite.
* `producer/produce_events.py`: simulated web traffic, sent to Kafka or written to a file with its ground truth.
* `sql/init.sql`: creates the Postgres tables (the JDBC connector does not create them).
* `docker-compose.local.yml`: local Kafka, Postgres, and producer.

#### How To Run the Project
Locally, with simulated traffic:
1. `cp example.env flink-env.env`
2. `make local-up` to start Flink, Kafka, and Postgres.
3. `make produce` to send the simulated traffic.
4. `make local-assignment` to submit the job (Flink UI: http://localhost:8081).
5. `make results` to see the per-host averages. Sessions that ended in the last few minutes of the simulated traffic stay open until newer events move the watermark past them, which is how session windows behave on a live stream.
6. `make test` to run the tests. `make local-down` to stop everything.

Against the hosted bootcamp Kafka: fill in the Kafka values in `flink-env.env`, run `make up`, and then `make assignment`.
