"""
Simulated web traffic for the sessionization job.

Generates browsing sessions for many visitors across three sites and sends them to
Kafka as JSON events in the same shape as the bootcamp's web traffic topic:
    {"ip": "...", "host": "...", "url": "...", "referrer": "...", "event_time": "2026-12-01T09:00:00.000Z"}

Events are sent in event-time order with a little jitter (up to 10 seconds out of order),
which the job's 15-second watermark absorbs. Because sessions are generated on purpose,
the script also knows the true number of sessions and can write that "ground truth"
to a file, so the job's output can be checked against it.

Usage:
    python produce_events.py --bootstrap kafka:9092 --topic web_events
    python produce_events.py --output events.json --truth truth.json   # write a file instead of Kafka
"""
import argparse
import json
import random
import time
from datetime import datetime, timedelta, timezone

# Site profiles: how many visitors, sessions per visitor, and events per session.
SITES = {
    "zachwilson.techcreator.io": {"visitors": 120, "sessions": (1, 3), "events": (3, 12)},
    "zachwilson.tech":           {"visitors": 200, "sessions": (1, 2), "events": (1, 5)},
    "lulu.techcreator.io":       {"visitors": 80,  "sessions": (1, 3), "events": (2, 8)},
}
PAGES = ["/", "/blog", "/courses", "/about", "/newsletter", "/pricing", "/contact"]
REFERRERS = ["", "https://www.google.com/", "https://www.linkedin.com/", "https://x.com/"]

SESSION_GAP = timedelta(minutes=5)
START = datetime(2026, 12, 1, 9, 0, tzinfo=timezone.utc)
SIMULATED_HOURS = 3


def fmt(ts):
    return ts.strftime("%Y-%m-%dT%H:%M:%S.") + "{:03d}Z".format(ts.microsecond // 1000)


def generate(seed):
    rng = random.Random(seed)
    events, truth = [], []
    used_ips = set()
    for host, p in SITES.items():
        for _ in range(p["visitors"]):
            ip = "{}.{}.{}.{}".format(rng.randint(11, 223), rng.randint(0, 255),
                                      rng.randint(0, 255), rng.randint(1, 254))
            while ip in used_ips:
                ip = ip.rsplit(".", 1)[0] + "." + str(rng.randint(1, 254))
            used_ips.add(ip)
            t = START + timedelta(seconds=rng.randint(0, 3600))
            for _ in range(rng.randint(*p["sessions"])):
                n_events = rng.randint(*p["events"])
                first = t
                for i in range(n_events):
                    events.append({"ip": ip, "host": host, "url": rng.choice(PAGES),
                                   "referrer": rng.choice(REFERRERS) if i == 0 else "",
                                   "event_time": t})
                    if i < n_events - 1:
                        t += timedelta(seconds=rng.randint(5, 240))   # always under the 5-minute gap
                truth.append({"ip": ip, "host": host, "session_start": fmt(first),
                              "last_event": fmt(t), "event_count": n_events})
                t += timedelta(minutes=rng.randint(10, 45))          # always over the 5-minute gap
    events.sort(key=lambda e: e["event_time"])
    # Shuffle neighbours by up to 10 seconds to simulate events arriving slightly out of order.
    jittered = sorted(events, key=lambda e: e["event_time"] + timedelta(seconds=rng.uniform(0, 10)))
    for e in jittered:
        e["event_time"] = fmt(e["event_time"])
    return jittered, truth


def send_to_kafka(events, bootstrap, topic):
    from kafka import KafkaProducer
    from kafka.errors import NoBrokersAvailable

    for attempt in range(30):
        try:
            producer = KafkaProducer(bootstrap_servers=bootstrap,
                                     value_serializer=lambda v: json.dumps(v).encode("utf-8"))
            break
        except NoBrokersAvailable:
            print("Waiting for Kafka at {} ...".format(bootstrap))
            time.sleep(2)
    else:
        raise SystemExit("Kafka is not reachable at {}".format(bootstrap))

    for e in events:
        producer.send(topic, e)
    producer.flush()
    print("Sent {} events to topic '{}'".format(len(events), topic))


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--bootstrap", default="kafka:9092")
    parser.add_argument("--topic", default="web_events")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--output", help="write events to this JSON-lines file instead of Kafka")
    parser.add_argument("--truth", help="write the generated sessions (ground truth) to this file")
    args = parser.parse_args()

    events, truth = generate(args.seed)
    print("Generated {} events in {} sessions across {} sites".format(len(events), len(truth), len(SITES)))

    if args.truth:
        with open(args.truth, "w") as f:
            json.dump(truth, f, indent=1)
    if args.output:
        with open(args.output, "w") as f:
            for e in events:
                f.write(json.dumps(e) + "\n")
    else:
        send_to_kafka(events, args.bootstrap, args.topic)


if __name__ == "__main__":
    main()
