"""
Tests for the sessionization logic in src/job/assignment.py.

The job's Kafka source is swapped for a small JSON file with the same schema and
watermark, so the session windows run exactly as in production. The file is bounded,
so when it ends Flink closes every open session and the results can be checked.

Run inside the Flink container:  make test
"""
import json
import os
import tempfile

import pytest
from pyflink.table import EnvironmentSettings, TableEnvironment

from job.assignment import (EVENT_TIME_PATTERN, WATERMARK_DELAY,
                            average_events_per_session, sessionize)


@pytest.fixture(scope="module")
def t_env():
    env = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
    env.get_config().set("parallelism.default", "1")
    return env


def ts(minutes, seconds=0):
    """Event time on a fixed day, as the producer writes it."""
    total = int(minutes * 60) + seconds
    return "2026-12-01T09:{:02d}:{:02d}.000Z".format(total // 60, total % 60)


def load_events(t_env, events, name):
    """Register a bounded source with the same columns and watermark as the Kafka table."""
    folder = tempfile.mkdtemp()
    with open(os.path.join(folder, "events.json"), "w") as f:
        for ip, host, event_time in events:
            f.write(json.dumps({"ip": ip, "host": host, "event_time": event_time}) + "\n")
    t_env.execute_sql(f"""
        CREATE TEMPORARY TABLE {name} (
            ip VARCHAR,
            host VARCHAR,
            event_time VARCHAR,
            event_timestamp AS TO_TIMESTAMP(event_time, '{EVENT_TIME_PATTERN}'),
            WATERMARK FOR event_timestamp AS event_timestamp - {WATERMARK_DELAY}
        ) WITH (
            'connector' = 'filesystem',
            'path' = '{folder}',
            'format' = 'json'
        )
    """)
    return name


def session_rows(t_env, source):
    with sessionize(t_env, source).execute().collect() as results:
        return sorted((r[0], r[1], str(r[2]), str(r[3]), r[4]) for r in results)


def test_events_within_five_minutes_form_one_session(t_env):
    source = load_events(t_env, [
        ("1.1.1.1", "zachwilson.tech", ts(0)),
        ("1.1.1.1", "zachwilson.tech", ts(2)),
        ("1.1.1.1", "zachwilson.tech", ts(6)),   # 4 minutes after the previous event
    ], "one_session")
    rows = session_rows(t_env, source)
    assert len(rows) == 1
    ip, host, start, end, count = rows[0]
    assert count == 3
    assert start.startswith("2026-12-01 09:00:00")
    assert end.startswith("2026-12-01 09:11:00")   # last event + 5-minute gap


def test_gap_longer_than_five_minutes_starts_a_new_session(t_env):
    source = load_events(t_env, [
        ("1.1.1.1", "zachwilson.tech", ts(0)),
        ("1.1.1.1", "zachwilson.tech", ts(1)),
        ("1.1.1.1", "zachwilson.tech", ts(7)),   # 6 minutes later
    ], "two_sessions")
    counts = [r[4] for r in session_rows(t_env, source)]
    assert counts == [2, 1]


def test_sessions_are_separate_per_ip_and_per_host(t_env):
    source = load_events(t_env, [
        ("1.1.1.1", "zachwilson.tech", ts(0)),
        ("1.1.1.1", "zachwilson.tech", ts(1)),
        ("2.2.2.2", "zachwilson.tech", ts(0)),             # different ip
        ("1.1.1.1", "lulu.techcreator.io", ts(1)),          # same ip, different host
    ], "per_key")
    rows = session_rows(t_env, source)
    assert [(r[0], r[1], r[4]) for r in rows] == [
        ("1.1.1.1", "lulu.techcreator.io", 1),
        ("1.1.1.1", "zachwilson.tech", 2),
        ("2.2.2.2", "zachwilson.tech", 1),
    ]


def test_slightly_out_of_order_events_are_still_counted(t_env):
    source = load_events(t_env, [
        ("1.1.1.1", "zachwilson.tech", ts(0)),
        ("1.1.1.1", "zachwilson.tech", ts(1, 20)),
        ("1.1.1.1", "zachwilson.tech", ts(1, 10)),   # arrives 10 s late, within the 15 s watermark
    ], "out_of_order")
    counts = [r[4] for r in session_rows(t_env, source)]
    assert counts == [3]


def test_average_events_per_session_by_host(t_env):
    source = load_events(t_env, [
        # zachwilson.tech: sessions of 3 and 1 events -> average 2.0
        ("1.1.1.1", "zachwilson.tech", ts(0)),
        ("1.1.1.1", "zachwilson.tech", ts(1)),
        ("1.1.1.1", "zachwilson.tech", ts(2)),
        ("2.2.2.2", "zachwilson.tech", ts(0)),
        # lulu.techcreator.io: sessions of 2 and 4 events -> average 3.0
        ("3.3.3.3", "lulu.techcreator.io", ts(0)),
        ("3.3.3.3", "lulu.techcreator.io", ts(1)),
        ("4.4.4.4", "lulu.techcreator.io", ts(0)),
        ("4.4.4.4", "lulu.techcreator.io", ts(1)),
        ("4.4.4.4", "lulu.techcreator.io", ts(2)),
        ("4.4.4.4", "lulu.techcreator.io", ts(3)),
    ], "averages")
    averages = average_events_per_session(sessionize(t_env, source))
    # The average is an updating result; keep the final value for each host.
    final = {}
    with averages.execute().collect() as results:
        for row in results:
            if row.get_row_kind().name in ("INSERT", "UPDATE_AFTER"):
                final[row[0]] = (row[1], row[2])
    assert final == {
        "zachwilson.tech": (2, 2.0),
        "lulu.techcreator.io": (2, 3.0),
    }


def test_simulated_traffic_matches_ground_truth(t_env):
    """End to end: thousands of simulated events, slightly out of order, give back exactly
    the sessions the producer generated, and the same per-host averages."""
    import sys
    sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "producer"))
    from produce_events import generate

    events, truth = generate(seed=42)
    source = load_events(t_env, [(e["ip"], e["host"], e["event_time"]) for e in events], "simulated")

    expected = sorted((s["ip"], s["host"], s["session_start"][:19].replace("T", " "), s["event_count"])
                      for s in truth)
    actual = sorted((r[0], r[1], r[2][:19], r[4]) for r in session_rows(t_env, source))
    assert actual == expected

    final = {}
    with average_events_per_session(sessionize(t_env, source)).execute().collect() as results:
        for row in results:
            if row.get_row_kind().name in ("INSERT", "UPDATE_AFTER"):
                final[row[0]] = (row[1], round(row[2], 3))
    by_host = {}
    for s in truth:
        by_host.setdefault(s["host"], []).append(s["event_count"])
    assert final == {h: (len(c), round(sum(c) / len(c), 3)) for h, c in by_host.items()}
    print("\nSessions:", len(actual), "| averages:", final)
