import json
import os
import psycopg2
from confluent_kafka import Consumer
from psycopg2.extras import execute_values

TOPIC = "listening_events"
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://skipstream:skipstream@localhost:5432/skipstream")

# 1. Connect to Postgres and create the table (only if it doesn't exist yet)
conn = psycopg2.connect(DATABASE_URL)
with conn, conn.cursor() as cur:
    cur.execute("""
        CREATE TABLE IF NOT EXISTS listening_events (
            event_id            UUID PRIMARY KEY,
            event_ts            TIMESTAMPTZ NOT NULL,
            user_id             TEXT NOT NULL,
            session_id          TEXT NOT NULL,
            track_id            TEXT NOT NULL,
            genre               TEXT NOT NULL,
            source              TEXT NOT NULL,
            device              TEXT NOT NULL,
            country             TEXT NOT NULL,
            position_in_session INTEGER NOT NULL,
            track_duration_ms   INTEGER NOT NULL,
            ms_played           INTEGER NOT NULL,
            skipped             BOOLEAN NOT NULL
        )
    """)

COLUMNS = ["event_id", "event_ts", "user_id", "session_id", "track_id", "genre", "source",
           "device", "country", "position_in_session", "track_duration_ms", "ms_played", "skipped"]
INSERT_SQL = (f"INSERT INTO listening_events ({', '.join(COLUMNS)}) VALUES %s "
              "ON CONFLICT (event_id) DO NOTHING")

# 2. Connect to Kafka as a consumer in our own group
consumer = Consumer({
    "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP", "localhost:9094"),
    "group.id": "skipstream-storage",    # Kafka remembers this group's bookmark
    "auto.offset.reset": "earliest",     # first run ever: start from the oldest event
    "enable.auto.commit": False,         # we move the bookmark ourselves, after saving
})
consumer.subscribe([TOPIC])

# 3. Loop forever: read a batch -> save to DB -> move the bookmark
stored = 0
while True:
    messages = consumer.consume(num_messages=200, timeout=1.0)  # up to 200, wait max 1s
    rows = []
    for m in messages:
        if m.error():
            print("kafka error:", m.error())
            continue
        event = json.loads(m.value())                  # JSON text -> Python dict
        rows.append(tuple(event[c] for c in COLUMNS))  # dict -> row in column order
    if not rows:
        continue

    with conn, conn.cursor() as cur:
        execute_values(cur, INSERT_SQL, rows)          # insert all rows in one go
    consumer.commit(asynchronous=False)                # only now move the bookmark
    stored += len(rows)
    print(f"stored {stored} events")