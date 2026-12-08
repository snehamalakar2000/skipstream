# 🎧 SkipStream: real-time music listening analytics

**Live dashboard:** https://skipstream-sneha3.streamlit.app

A real-time streaming pipeline for a music-streaming app. Listening events flow through **Apache Kafka**, are stored in **PostgreSQL**, and a stream-processing consumer detects **genre skip-rate spikes** within about a minute. A **Streamlit** dashboard shows everything live.

---

## The story

For a music-streaming product, **skips are a core signal of listener satisfaction**. A single skip says "this isn't what I wanted"; a wave of skips means annoyed listeners who may stop using the app.

The product question this system answers:

> **Is any genre suddenly being skipped much more than usual, right now?**

This needs to be real-time: if the recommendation system starts pushing the wrong songs, listeners are hurt every minute it goes unnoticed. Catching it in one minute instead of in next week's report is the reason to use streaming here.

## Data source

**Synthetic**, from a generator I wrote (`generator.py`). Instead of uniform random numbers, it simulates realistic listening behavior:

| Behavior | How it is modeled |
|---|---|
| **Users** (400) | Each has 1–3 favorite genres (an affinity score per genre), a home country, a main device, and a personal tendency to skip |
| **Tracks** (3,000) | Genre, duration (lognormal, ~3.5 min), popularity (Beta(2, 5): most tracks niche, a few hits) |
| **Sessions** | ~60 people listen at any moment; sessions last ~12 tracks on average |
| **Skip decision** | A logistic model: P(skip) rises for disliked genres, niche tracks, radio and algorithmic mixes, phones, and right after another skip; it falls for searched songs, albums, smart speakers and cars |
| **Time to skip** | ~70% of skips happen in the first 30 seconds |
| **Incident** | Every 4 minutes, for 90 seconds, a **bad recommendation push** forces 15 unpopular tracks from one genre into everyone's playlists, mixes and radio. That genre's skip rate spikes, and the pipeline should catch it |

Because I planted the incidents, I know exactly when and where a spike happens, which makes it possible to check that the alerting actually works.

**Each event (13 fields):**

| Field | Type | Example |
|---|---|---|
| `event_id` | unique id (UUID) | `24832dab-...` |
| `event_ts` | timestamp (UTC) | `2026-12-07T18:12:19+00:00` |
| `user_id` | id | `u_0220` |
| `session_id` | id | `ca7319679176` |
| `track_id` | id | `t_00179` |
| `genre` | category | `indie` |
| `source` | category | `playlist`, `algorithmic_mix`, `radio`, `album`, `search` |
| `device` | category | `mobile`, `desktop`, `smart_speaker`, `car`, `tv` |
| `country` | category | `GB` |
| `position_in_session` | numeric | `3` |
| `track_duration_ms` | numeric | `220112` |
| `ms_played` | numeric | `8326` |
| `skipped` | boolean | `true` |

The producer sends ~4 events per second, with random (exponential) gaps like real independent users.

## Architecture

```mermaid
flowchart LR
    G[generator.py<br/>synthetic listening events] --> P[producer.py]
    P -->|key = user_id| K[(Kafka topic<br/>listening_events<br/>3 partitions)]
    K -->|group: skipstream-storage| S[consumer_storage.py]
    K -->|group: skipstream-analytics| A[consumer_processing.py]
    S --> T1[(listening_events<br/>one row per event)]
    A --> T2[(genre_minute_stats<br/>per-minute totals)]
    A --> T3[(skip_alerts<br/>skip-spike alerts)]
    K -->|group: skipstream-predictions| M[consumer_prediction.py<br/>skip-prediction model]
    M --> T4[(skip_predictions<br/>predicted vs actual)]
    T1 --> D[Streamlit dashboard<br/>auto-refresh every 5 s]
    T2 --> D
    T3 --> D
    T4 --> D
```

- Kafka, the producer and the consumers run in Docker on my laptop (`docker-compose.yml`).
- The database is a cloud **PostgreSQL** (Neon), so the deployed dashboard on Streamlit Community Cloud can read the same data the consumers write.

## Kafka

- **Topic:** `listening_events`, 3 partitions.
- **Message key: `user_id`.** Kafka sends every message with the same key to the same partition, so each listener's events stay in the order they happened, which matters because whether someone skips depends on what they just did.
- **Two consumer groups**, each with its own bookmark (offset), so both receive every event independently:
  - `skipstream-storage` saves raw events
  - `skipstream-analytics` computes the derived results
  - `skipstream-predictions` scores every new event with the skip-prediction model

Both consumers commit offsets **only after** the database write succeeds, so a crash never loses events.

## Database

**`listening_events`**: one column per event field (not a JSON blob). `event_id` is the primary key and inserts use `ON CONFLICT (event_id) DO NOTHING`, so an event read twice after a restart is never stored twice.

## Stream processing (derived results)

`consumer_processing.py` does more than copy events. Every 2 seconds it:

1. **Per-minute totals** → `genre_minute_stats`: plays, skips and listening time per genre per 1-minute tumbling window, added to the existing row with an upsert.
2. **Skip-spike alerts** → `skip_alerts`: for each genre in the current minute, it raises an alert when **all three** checks pass:

| Check | Rule | Why |
|---|---|---|
| Enough data | ≥ 20 plays this minute | Ignore tiny samples (e.g., 2 plays, 100% skipped) |
| Big jump | ≥ 15 points above the genre's baseline | Ignore changes too small to matter |
| Not luck | z ≥ 3 | Ignore jumps that random variation explains |

The **baseline** is the genre's skip rate over the previous ~10 minutes, leaving out the most recent minute so a spike does not inflate its own baseline. The z-score is a one-sided test for a proportion:

```
z = (skip rate this minute − baseline) / √( baseline × (1 − baseline) / plays )
```

## Additional functionality: skip prediction (sequential modeling)

**Question:** when a song starts, can we predict whether this listener will skip it, using what they did earlier in the stream?

`consumer_prediction.py` is a third consumer (group `skipstream-predictions`). For every new event it:

1. Builds features from the listener's history **before** seeing this event's outcome
2. Predicts the chance of a skip with two logistic-regression models
3. Saves both predictions and the actual outcome to `skip_predictions`
4. Adds the outcome to the listener's history for their next play

| Model | Features |
|---|---|
| **Baseline** | Context only: source, device, genre, position in session |
| **With listener history** | Context + skipped the previous track? + skips so far this session + the user's past skip rate + the user's past skip rate on this genre |

**Why this is sequential:** the history features come from the order of each listener's events. That's why the Kafka key is `user_id`: one listener's events stay in order, so "what they did just before" is always correct.

**Training:** every 5 minutes both models retrain on the newest 6,000 stored events (~25 minutes). History features in training are computed only from **earlier** events (SQL window functions over each session, cumulative counts per user), so the model never sees the answer. Past skip rates are smoothed toward the overall rate so a new listener with 1 play doesn't get a 0% or 100% rate.

**Evaluation:** a time-based holdout at training (older 80% → newest 20%), then live scoring of every new event against what actually happened. The dashboard shows live AUC for both models, accuracy vs. always guessing "no skip", a calibration chart and AUC per minute.

**Results** (live, 3,572 plays scored over 15 minutes on Dec 7, 2026):

| | AUC | Accuracy |
|---|---|---|
| Always guess "no skip" | 0.500 | 55.3% |
| Baseline (context only) | 0.704 | n/a |
| **With listener history** | **0.762** | **69.2%** |

- Listener history adds **+0.058 AUC** over the baseline, and the model beats the baseline in **every minute**.
- **Calibration** is close to perfect: when the model predicts a 70% chance of a skip, about 70% of those plays are skipped.
- Holdout AUC at training time (0.750 vs. 0.697) matches the live result, so the model is not overfitting.

The strongest learned effects match how the data behaves: the listener's past skip rate on the genre, radio (+) vs. search (−), and skipping the previous track (+).

## Dashboard

Auto-refreshes every 5 seconds:

- **Alert banner**: shows any skip spike from the last 2 minutes
- **Summary numbers**: total events, plays, active listeners, skip rate (with change vs. the previous 5 minutes), average minutes per play, share of skips in the first 30 seconds
- **Charts**: skip-rate heatmap by genre and minute (from the derived table), events per 10 seconds, seconds listened before skipping, skip rate by source, skip rate by device
- **Skip prediction**: live AUC (with history vs. baseline), accuracy vs. always "no skip", calibration chart, AUC per minute
- **Tables**: alert log and latest events

## Outcome

- Events reach the dashboard within a few seconds of being generated, and the stream runs unattended.
- The alert catches the injected bad pushes, for example:
  - *rock: 60% of plays skipped this minute vs 35% normally (96 plays, z=5.3)*
  - *rock: 51% of plays skipped this minute vs 29% normally (92 plays, z=4.6)*
- The planted behavior shows up in the live data: searched songs are skipped least (~21%) and radio most (~51%); smart speakers and cars have the lowest skip rates; ~70% of skips happen in the first 30 seconds.

## How to run

**Requirements:** Docker Desktop, and Python 3.12 for the dashboard.

```bash
# 1. (Optional) use a cloud database: copy the template and fill in DATABASE_URL
cp .env.example .env

# 2. Start Kafka, Postgres, the producer and all three consumers (one command)
docker compose up -d --build

# 3. Check that all 6 services are running
docker compose ps

# 4. Run the dashboard locally
python -m venv skipstream-env && source skipstream-env/bin/activate
pip install -r requirements.txt
cp .streamlit/secrets.toml.example .streamlit/secrets.toml   # then fill in DATABASE_URL
python -m streamlit run streamlit_app.py
```

Without a `.env`, the consumers write to the local Postgres container (`postgresql://skipstream:skipstream@localhost:5432/skipstream` from your Mac).

**Stop everything:** `docker compose down`

## Deployment

- **Dashboard:** Streamlit Community Cloud, main file `streamlit_app.py`, with `DATABASE_URL` set in the app's Secrets.
- **Database:** Neon (serverless PostgreSQL).
- **Pipeline:** runs locally with Docker and writes to Neon. The dashboard shows live numbers while the pipeline is running.

Secrets (`.env`, `.streamlit/secrets.toml`) are never committed; see `.env.example` and `.streamlit/secrets.toml.example`.

## Repository structure

| File | Purpose |
|---|---|
| `generator.py` | Synthetic users, tracks, sessions, skip model, injected incidents |
| `producer.py` | Sends events to Kafka with `user_id` as the key |
| `consumer_storage.py` | Saves every event to `listening_events` |
| `consumer_processing.py` | Per-minute genre stats and skip-spike alerts |
| `consumer_prediction.py` | Skip-prediction model: trains, scores every new event, saves predicted vs. actual |
| `streamlit_app.py` | Streamlit dashboard |
| `docker-compose.yml` | Kafka, Postgres, producer and consumers |
| `Dockerfile`, `requirements-pipeline.txt` | Image for the pipeline scripts |
| `requirements.txt` | Dashboard packages (used by Streamlit Cloud) |

## Limitations and next steps

- **Synthetic data:** the effects are hand-set assumptions, chosen to be directionally realistic. With real listening data, I would estimate them instead.
- **Skip prediction model:** the synthetic data has patterns I planted, so the model recovers them by design. With real data, I'd add features such as time of day and track similarity, and try a sequence model.
- **Generator restarts:** users and tracks are created from a fixed random seed, so a restarted producer has the same listeners with the same tastes.
- **Exactly-once counting:** if the processing consumer crashes after writing to the database but before committing its offset, a batch could be counted twice in `genre_minute_stats`. Kafka transactions or storing offsets in the database would fix this.
