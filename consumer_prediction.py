"""
Additional functionality (sequential modeling): skip prediction.

For every new listening event, predict the chance the listener skips the track,
using what that listener did EARLIER in the stream. Then compare the prediction
with what actually happened.

Two logistic-regression models are trained on events already in the database:
  baseline: context only  -> source, device, genre, position in session
  full:     context + the listener's history
            -> skipped the previous track?, skips so far this session,
               the user's past skip rate, and their past skip rate on this genre

If the full model beats the baseline, the listener's recent behavior carries
real signal. This is why the Kafka key is user_id: each listener's events
arrive in order, so "what they did just before" is always correct.

Every 5 minutes both models are retrained on the newest data.
"""
import json
import os
import time
from datetime import datetime, timezone

import pandas as pd
import psycopg2
from confluent_kafka import Consumer
from psycopg2.extras import execute_values
from sklearn.compose import ColumnTransformer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import roc_auc_score
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

TOPIC = "listening_events"
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://skipstream:skipstream@localhost:5432/skipstream")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9094")

RETRAIN_EVERY_S = 300    # retrain every 5 minutes
TRAIN_ROWS = 6000        # train on the newest 6,000 stored events (~25 min)
MIN_TRAIN_ROWS = 1000    # don't train on less than this
PRIOR_PLAYS = 20         # smoothing: a new user counts as 20 "average" plays
PRIOR_GENRE_PLAYS = 5    # smoothing for a user's skip rate on one genre

CATEGORICAL = ["source", "device", "genre"]
BASE_NUMERIC = ["position_in_session"]
HISTORY = ["prev_skipped", "session_skips_before", "user_skip_rate", "user_genre_skip_rate"]
FEATURES = {
    "baseline": CATEGORICAL + BASE_NUMERIC,
    "full": CATEGORICAL + BASE_NUMERIC + HISTORY,
}

SCHEMA = """
CREATE TABLE IF NOT EXISTS skip_predictions (
    event_id        UUID PRIMARY KEY,
    event_ts        TIMESTAMPTZ NOT NULL,
    user_id         TEXT NOT NULL,
    genre           TEXT NOT NULL,
    actual_skipped  BOOLEAN NOT NULL,
    p_skip_full     DOUBLE PRECISION NOT NULL,   -- model WITH listener history
    p_skip_baseline DOUBLE PRECISION NOT NULL,   -- model WITHOUT listener history
    model_trained_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_pred_ts ON skip_predictions (event_ts);

CREATE TABLE IF NOT EXISTS model_training (
    trained_at      TIMESTAMPTZ PRIMARY KEY,
    train_rows      INTEGER NOT NULL,
    holdout_auc_full     DOUBLE PRECISION NOT NULL,
    holdout_auc_baseline DOUBLE PRECISION NOT NULL
);
"""

# For each stored event, work out the history features from the events BEFORE it.
TRAIN_SQL = """
SELECT event_ts, user_id, session_id, source, device, genre, position_in_session,
       skipped::int AS skipped,
       COALESCE(LAG(skipped) OVER s, FALSE)::int AS prev_skipped,
       COALESCE(SUM(skipped::int) OVER (PARTITION BY session_id ORDER BY event_ts
                ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING), 0) AS session_skips_before
FROM (SELECT * FROM listening_events ORDER BY event_ts DESC LIMIT %s) AS recent
WINDOW s AS (PARTITION BY session_id ORDER BY event_ts)
ORDER BY event_ts
"""


def make_model(numeric):
    """One-hot encode categories, scale numbers, then logistic regression."""
    prep = ColumnTransformer([
        ("categories", OneHotEncoder(handle_unknown="ignore"), CATEGORICAL),
        ("numbers", StandardScaler(), numeric),
    ])
    return make_pipeline(prep, LogisticRegression(max_iter=1000))


def train(df):
    """
    df: stored events with prev_skipped and session_skips_before already computed.
    Returns the two models, their holdout AUCs, and the history to continue from.
    """
    df = df.sort_values("event_ts").reset_index(drop=True)
    overall_rate = float(df["skipped"].mean())

    # User's skip rate from their EARLIER plays only (no peeking at the answer),
    # pulled toward the overall rate when they have few plays.
    by_user = df.groupby("user_id")["skipped"]
    plays_before = by_user.cumcount()
    skips_before = by_user.cumsum() - df["skipped"]
    df["user_skip_rate"] = (skips_before + PRIOR_PLAYS * overall_rate) / (plays_before + PRIOR_PLAYS)
    # Same idea for this user on this genre: captures genre taste
    by_user_genre = df.groupby(["user_id", "genre"])["skipped"]
    ug_plays_before = by_user_genre.cumcount()
    ug_skips_before = by_user_genre.cumsum() - df["skipped"]
    df["user_genre_skip_rate"] = ((ug_skips_before + PRIOR_GENRE_PLAYS * df["user_skip_rate"])
                                  / (ug_plays_before + PRIOR_GENRE_PLAYS))

    # Honest check: train on the older 80%, test on the newest 20% (like the future)
    cut = int(len(df) * 0.8)
    older, newer = df.iloc[:cut], df.iloc[cut:]
    models, holdout_auc = {}, {}
    for name, cols in FEATURES.items():
        numeric = [c for c in cols if c not in CATEGORICAL]
        check = make_model(numeric).fit(older[cols], older["skipped"])
        holdout_auc[name] = roc_auc_score(newer["skipped"], check.predict_proba(newer[cols])[:, 1])
        models[name] = make_model(numeric).fit(df[cols], df["skipped"])   # final model uses all rows

    # History to carry into the live stream
    users = {u: [len(g), int(g.sum())] for u, g in by_user}            # user -> [plays, skips]
    user_genres = {k: [len(g), int(g.sum())] for k, g in by_user_genre}  # (user, genre) -> [plays, skips]
    sessions = {}
    for sid, g in df.groupby("session_id"):
        sessions[sid] = {"last_skipped": int(g["skipped"].iloc[-1]), "skips": int(g["skipped"].sum())}
    return models, holdout_auc, overall_rate, users, user_genres, sessions


def featurize(event, users, user_genres, sessions, overall_rate):
    """Build one event's features from history, THEN add this event's outcome to history."""
    s = sessions.setdefault(event["session_id"], {"last_skipped": 0, "skips": 0})
    u = users.setdefault(event["user_id"], [0, 0])
    ug = user_genres.setdefault((event["user_id"], event["genre"]), [0, 0])
    user_rate = (u[1] + PRIOR_PLAYS * overall_rate) / (u[0] + PRIOR_PLAYS)
    row = {
        "source": event["source"],
        "device": event["device"],
        "genre": event["genre"],
        "position_in_session": event["position_in_session"],
        "prev_skipped": s["last_skipped"],
        "session_skips_before": s["skips"],
        "user_skip_rate": user_rate,
        "user_genre_skip_rate": (ug[1] + PRIOR_GENRE_PLAYS * user_rate) / (ug[0] + PRIOR_GENRE_PLAYS),
    }
    skipped = int(event["skipped"])
    s["last_skipped"] = skipped
    s["skips"] += skipped
    u[0] += 1
    u[1] += skipped
    ug[0] += 1
    ug[1] += skipped
    return row


def load_training_data(conn):
    with conn.cursor() as cur:
        cur.execute(TRAIN_SQL, (TRAIN_ROWS,))
        cols = [d[0] for d in cur.description]
        return pd.DataFrame(cur.fetchall(), columns=cols)


def main():
    conn = psycopg2.connect(DATABASE_URL)
    with conn, conn.cursor() as cur:
        cur.execute(SCHEMA)

    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": "skipstream-predictions",   # its own group: gets every event
        "auto.offset.reset": "latest",          # only predict events that arrive from now on
        "enable.auto.commit": False,
    })
    consumer.subscribe([TOPIC])

    models, trained_at, last_try = None, None, 0
    users, user_genres, sessions, overall_rate = {}, {}, {}, 0.4

    while True:
        # ---- (re)train every 5 minutes; until the first model exists, try every 30 s ----
        wait = RETRAIN_EVERY_S if models else 30
        if time.time() - last_try > wait:
            last_try = time.time()
            df = load_training_data(conn)
            if len(df) >= MIN_TRAIN_ROWS:
                models, auc, overall_rate, users, user_genres, sessions = train(df)
                trained_at = datetime.now(timezone.utc)
                with conn, conn.cursor() as cur:
                    cur.execute("INSERT INTO model_training VALUES (%s, %s, %s, %s)",
                                (trained_at, len(df), float(auc["full"]), float(auc["baseline"])))
                print(f"[model] trained on {len(df)} events | holdout AUC "
                      f"full={auc['full']:.3f} baseline={auc['baseline']:.3f}")
            else:
                print(f"[model] waiting for data ({len(df)}/{MIN_TRAIN_ROWS} events stored)")

        # ---- predict each new event ----
        msgs = [m for m in consumer.consume(num_messages=200, timeout=1.0) if not m.error()]
        if not msgs:
            continue
        events = [json.loads(m.value()) for m in msgs]
        rows = pd.DataFrame([featurize(e, users, user_genres, sessions, overall_rate) for e in events])
        if models is None:
            consumer.commit(asynchronous=False)   # no model yet: just keep history up to date
            continue

        p_full = models["full"].predict_proba(rows[FEATURES["full"]])[:, 1]
        p_base = models["baseline"].predict_proba(rows[FEATURES["baseline"]])[:, 1]
        out = [(e["event_id"], e["event_ts"], e["user_id"], e["genre"], e["skipped"],
                float(pf), float(pb), trained_at)
               for e, pf, pb in zip(events, p_full, p_base)]
        with conn, conn.cursor() as cur:
            execute_values(cur, "INSERT INTO skip_predictions VALUES %s ON CONFLICT (event_id) DO NOTHING", out)
        consumer.commit(asynchronous=False)


if __name__ == "__main__":
    main()
