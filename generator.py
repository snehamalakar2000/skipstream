import math
import random
import time   # NEW: to know how long the producer has been running
import uuid
from datetime import datetime, timezone

# How common each option is (weights, not exact probabilities)
GENRES = {"pop": 0.20, "hip_hop": 0.16, "rock": 0.10, "latin": 0.09, "electronic": 0.08,
          "rnb": 0.08, "indie": 0.07, "kpop": 0.06, "country": 0.06, "lofi": 0.04,
          "jazz": 0.03, "classical": 0.03}
DEVICES = {"mobile": 0.62, "desktop": 0.18, "smart_speaker": 0.08, "car": 0.07, "tv": 0.05}
SOURCES = {"playlist": 0.36, "algorithmic_mix": 0.27, "radio": 0.14, "album": 0.12, "search": 0.11}
COUNTRIES = {"US": 0.34, "BR": 0.12, "MX": 0.09, "GB": 0.09, "DE": 0.08, "IN": 0.08,
             "JP": 0.06, "KR": 0.05, "FR": 0.05, "NP": 0.04}


def pick(weights):
    """Pick one key from a dict, using its values as weights."""
    return random.choices(list(weights), weights=list(weights.values()))[0]


def make_user(i):
    favorites = {pick(GENRES) for _ in range(random.choice([1, 2, 3]))}
    affinity = {g: random.uniform(0.75, 1.0) if g in favorites else random.uniform(0.02, 0.35)
                for g in GENRES}
    return {
        "user_id": f"u_{i:04d}",
        "country": pick(COUNTRIES),
        "main_device": pick(DEVICES),
        "affinity": affinity,
        "skip_propensity": random.gauss(0, 0.5),
    }


def make_track(i):
    duration_s = min(max(random.lognormvariate(math.log(210), 0.25), 90), 480)
    return {
        "track_id": f"t_{i:05d}",
        "genre": pick(GENRES),
        "duration_ms": int(duration_s * 1000),
        "popularity": random.betavariate(2, 5),
    }


random.seed(42)   # same users and tracks every time the producer restarts
USERS = [make_user(i) for i in range(400)]
TRACKS = [make_track(i) for i in range(3000)]
TRACKS_BY_GENRE = {g: [t for t in TRACKS if t["genre"] == g] for g in GENRES}
random.seed()     # back to fresh randomness for the listening itself

SOURCE_EFFECT = {"search": -1.1, "album": -0.6, "playlist": 0.0, "algorithmic_mix": 0.2, "radio": 0.45}
DEVICE_EFFECT = {"mobile": 0.15, "desktop": 0.0, "smart_speaker": -0.7, "car": -0.5, "tv": -0.3}

sessions = {}

# NEW: the "bad recommendation push" -------------------------------------------
START = time.time()          # when the producer started
INCIDENT_EVERY_S = 240       # a push happens every 4 minutes...
INCIDENT_LENGTH_S = 90       # ...and lasts 90 seconds
pushed_genre = None          # which genre is being pushed right now (None = no push)
pushed_tracks = []           # the 15 songs being pushed


def update_incident():       # NEW: turns the push on and off based on the clock
    global pushed_genre, pushed_tracks
    seconds_into_cycle = (time.time() - START) % INCIDENT_EVERY_S
    if seconds_into_cycle >= INCIDENT_EVERY_S - INCIDENT_LENGTH_S:   # last 90s of each 4 min
        if pushed_genre is None:
            pushed_genre = random.choice(["country", "jazz", "classical", "kpop", "rock"])
            least_popular = sorted(TRACKS_BY_GENRE[pushed_genre], key=lambda t: t["popularity"])
            pushed_tracks = least_popular[:15]
            print(f">>> INCIDENT: pushing '{pushed_genre}' to everyone")
    elif pushed_genre is not None:
        print(f">>> incident over ('{pushed_genre}')")
        pushed_genre = None
# -----------------------------------------------------------------------------


def start_session():
    idle_users = [u for u in USERS if u["user_id"] not in sessions]
    user = random.choice(idle_users)
    sessions[user["user_id"]] = {
        "user": user,
        "session_id": uuid.uuid4().hex[:12],
        "device": user["main_device"] if random.random() < 0.8 else pick(DEVICES),
        "source": pick(SOURCES),
        "position": 0,
        "length": max(1, int(random.expovariate(1 / 12))),
        "last_skipped": False,
    }


def choose_track(s):
    # NEW: during a push, 60% of app-chosen songs are replaced with the pushed songs
    if pushed_genre and s["source"] in ("algorithmic_mix", "playlist", "radio") and random.random() < 0.6:
        return random.choice(pushed_tracks)
    if s["source"] == "radio" and random.random() < 0.3:
        genre = pick(GENRES)
    else:
        genre = pick(s["user"]["affinity"])
    return random.choice(TRACKS_BY_GENRE[genre])


def skip_probability(s, track):
    user = s["user"]
    logit = (-1.1
             + user["skip_propensity"]
             + 3.0 * (0.5 - user["affinity"][track["genre"]])
             - 1.5 * (track["popularity"] - 0.3)
             + SOURCE_EFFECT[s["source"]]
             + DEVICE_EFFECT[s["device"]]
             + 0.03 * s["position"]
             + (0.6 if s["last_skipped"] else 0.0))
    return 1 / (1 + math.exp(-logit))


def next_event():
    update_incident()        # NEW: check the clock before every event
    while len(sessions) < 60:
        start_session()

    s = random.choice(list(sessions.values()))
    track = choose_track(s)
    s["position"] += 1
    skipped = random.random() < skip_probability(s, track)

    if not skipped:
        ms_played = track["duration_ms"]
    elif random.random() < 0.7:
        ms_played = int(random.gammavariate(2.0, 5000))
    else:
        ms_played = int(random.uniform(0.15, 0.85) * track["duration_ms"])
    ms_played = max(500, min(ms_played, track["duration_ms"] - 1000)) if skipped else ms_played
    s["last_skipped"] = skipped

    event = {
        "event_id": str(uuid.uuid4()),
        "event_ts": datetime.now(timezone.utc).isoformat(),
        "user_id": s["user"]["user_id"],
        "session_id": s["session_id"],
        "track_id": track["track_id"],
        "genre": track["genre"],
        "source": s["source"],
        "device": s["device"],
        "country": s["user"]["country"],
        "position_in_session": s["position"],
        "track_duration_ms": track["duration_ms"],
        "ms_played": ms_played,
        "skipped": skipped,
    }
    if s["position"] >= s["length"]:
        del sessions[s["user"]["user_id"]]
    return event


if __name__ == "__main__":
    print(next_event())
    events = [next_event() for _ in range(20000)]
    print("overall skip rate:", round(sum(e["skipped"] for e in events) / len(events), 2))
    for field in ["source", "device"]:
        rates = {}
        for value in {e[field] for e in events}:
            group = [e for e in events if e[field] == value]
            rates[value] = round(sum(e["skipped"] for e in group) / len(group), 2)
        print(field, dict(sorted(rates.items(), key=lambda kv: kv[1])))