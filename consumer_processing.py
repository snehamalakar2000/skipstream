import json
import os
import math   # NEW: for the square root
import time
from collections import defaultdict
from datetime import datetime, timedelta   # NEW: timedelta, for "10 minutes ago"

import psycopg2
from confluent_kafka import Consumer
from psycopg2.extras import execute_values

TOPIC = "listening_events"
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://skipstream:skipstream@localhost:5432/skipstream")
FLUSH_EVERY_S = 2

# NEW: alert settings
MIN_PLAYS = 20        # check 1: enough plays this minute
MIN_JUMP = 0.15       # check 2: at least 15 points above normal
MIN_Z = 3.0           # check 3: too big to be luck
MIN_HISTORY = 100     # need this many past plays (all genres) before alerting at all

conn = psycopg2.connect(DATABASE_URL)
with conn, conn.cursor() as cur:
    cur.execute("""
        CREATE TABLE IF NOT EXISTS genre_minute_stats (
            window_start   TIMESTAMPTZ NOT NULL,
            genre          TEXT NOT NULL,
            plays          INTEGER NOT NULL,
            skips          INTEGER NOT NULL,
            ms_played_sum  BIGINT NOT NULL,
            PRIMARY KEY (window_start, genre)
        )
    """)
    # NEW: the alerts table
    cur.execute("""
        CREATE TABLE IF NOT EXISTS skip_alerts (
            window_start   TIMESTAMPTZ NOT NULL,
            genre          TEXT NOT NULL,
            plays          INTEGER NOT NULL,
            skip_rate      DOUBLE PRECISION NOT NULL,
            baseline_rate  DOUBLE PRECISION NOT NULL,
            z_score        DOUBLE PRECISION NOT NULL,
            message        TEXT NOT NULL,
            created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY (window_start, genre)      -- at most one alert per genre per minute
        )
    """)

UPSERT_SQL = """
INSERT INTO genre_minute_stats (window_start, genre, plays, skips, ms_played_sum) VALUES %s
ON CONFLICT (window_start, genre) DO UPDATE SET
    plays         = genre_minute_stats.plays + EXCLUDED.plays,
    skips         = genre_minute_stats.skips + EXCLUDED.skips,
    ms_played_sum = genre_minute_stats.ms_played_sum + EXCLUDED.ms_played_sum
"""

# NEW: save an alert; if this genre already alerted this minute, refresh its numbers
ALERT_SQL = """
INSERT INTO skip_alerts (window_start, genre, plays, skip_rate, baseline_rate, z_score, message) VALUES %s
ON CONFLICT (window_start, genre) DO UPDATE SET
    plays = EXCLUDED.plays, skip_rate = EXCLUDED.skip_rate,
    baseline_rate = EXCLUDED.baseline_rate, z_score = EXCLUDED.z_score, message = EXCLUDED.message
"""


def find_alerts(rows, current_minute):   # NEW: the 3-check alert rule
    """rows = (window_start, genre, plays, skips) for the last ~12 minutes."""
    history = defaultdict(lambda: [0, 0])   # genre -> [past plays, past skips]
    all_history = [0, 0]                    # all genres together, as a fallback
    current = {}                            # genre -> (plays, skips) this minute

    for window_start, genre, plays, skips in rows:
        if window_start == current_minute:
            current[genre] = (plays, skips)
        elif window_start < current_minute - timedelta(minutes=1):   # skip the most recent minute
            history[genre][0] += plays
            history[genre][1] += skips
            all_history[0] += plays
            all_history[1] += skips

    if all_history[0] < MIN_HISTORY:
        return []   # just started: we don't know what "normal" is yet

    alerts = []
    for genre, (plays, skips) in current.items():
        if plays < MIN_PLAYS:                                   # check 1
            continue
        past_plays, past_skips = history[genre]
        if past_plays >= 40:
            baseline = past_skips / past_plays                  # this genre's normal
        else:
            baseline = all_history[1] / all_history[0]          # not enough history: use all genres
        baseline = min(max(baseline, 0.05), 0.95)               # keep it away from 0 and 1
        rate = skips / plays
        standard_error = math.sqrt(baseline * (1 - baseline) / plays)
        z = (rate - baseline) / standard_error
        if rate - baseline >= MIN_JUMP and z >= MIN_Z:          # checks 2 and 3
            message = (f"{genre}: {rate:.0%} of plays skipped this minute vs "
                       f"{baseline:.0%} normally ({plays} plays, z={z:.1f})")
            alerts.append((current_minute, genre, plays, rate, baseline, z, message))
    return alerts


consumer = Consumer({
    "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP", "localhost:9094"),
    "group.id": "skipstream-analytics",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
})
consumer.subscribe([TOPIC])

buffer = []
last_flush = time.time()
while True:
    for m in consumer.consume(num_messages=200, timeout=0.5):
        if not m.error():
            buffer.append(json.loads(m.value()))

    if not buffer or time.time() - last_flush < FLUSH_EVERY_S:
        continue

    counts = defaultdict(lambda: [0, 0, 0])
    for e in buffer:
        minute = datetime.fromisoformat(e["event_ts"]).replace(second=0, microsecond=0)
        c = counts[(minute, e["genre"])]
        c[0] += 1
        c[1] += int(e["skipped"])
        c[2] += e["ms_played"]

    rows = [(minute, genre, p, s, ms) for (minute, genre), (p, s, ms) in counts.items()]
    current_minute = max(minute for minute, _ in counts)   # NEW: the newest minute in this batch

    with conn, conn.cursor() as cur:
        execute_values(cur, UPSERT_SQL, rows)
        # NEW: read the last 12 minutes of the scoreboard and run the alert rule
        cur.execute("SELECT window_start, genre, plays, skips FROM genre_minute_stats "
                    "WHERE window_start >= %s", (current_minute - timedelta(minutes=12),))
        alerts = find_alerts(cur.fetchall(), current_minute)
        if alerts:
            execute_values(cur, ALERT_SQL, alerts)
    consumer.commit(asynchronous=False)

    for a in alerts:                                         # NEW
        print("🚨 ALERT:", a[-1])
    print(f"updated {len(rows)} minute/genre rows from {len(buffer)} events")
    buffer = []
    last_flush = time.time()