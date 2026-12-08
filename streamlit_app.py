import os

import altair as alt
import pandas as pd
import streamlit as st
from sqlalchemy import create_engine, text

st.set_page_config(page_title="SkipStream", page_icon="🎧", layout="wide")
ACCENT = "#2a6fdb"
REFRESH = "5s"


@st.cache_resource   # create the database connection once, then reuse it
def get_engine():
    try:
        url = st.secrets["DATABASE_URL"]   # used when deployed (step 7)
    except Exception:
        url = os.getenv("DATABASE_URL", "postgresql://skipstream:skipstream@localhost:5432/skipstream")
    url = url.replace("postgres://", "postgresql://", 1).replace("postgresql://", "postgresql+psycopg2://", 1)
    return create_engine(url, pool_pre_ping=True)

# "Now" for every query. While events are flowing it is the real now(); when the
# pipeline is stopped it becomes the time of the last stored event, so the page
# shows the last recorded window (a snapshot) instead of empty charts.
REF = {"sql": "now()", "ts": None, "live": True}


def q(sql):
    """Run a SQL query and return the result as a pandas table."""
    with get_engine().connect() as conn:
        return pd.read_sql(text(sql.replace("now()", REF["sql"])), conn)


def set_reference_time():
    REF["sql"] = "now()"
    latest = q("SELECT max(event_ts) AS latest, now() AS db_now FROM listening_events").iloc[0]
    if pd.isna(latest["latest"]):
        return
    latest_ts = pd.Timestamp(latest["latest"])
    REF["live"] = (pd.Timestamp(latest["db_now"]) - latest_ts) < pd.Timedelta(minutes=2)
    REF["ts"] = latest_ts if not REF["live"] else pd.Timestamp(latest["db_now"])
    if not REF["live"]:
        REF["sql"] = f"TIMESTAMPTZ '{latest_ts.isoformat()}'"


def bar(df, x, y, title):
    return (alt.Chart(df, title=title)
            .mark_bar(color=ACCENT, cornerRadiusEnd=4)
            .encode(x=alt.X(f"{x}:Q", title=None, axis=alt.Axis(format=".0%")),
                    y=alt.Y(f"{y}:N", sort="-x", title=None),
                    tooltip=[f"{y}:N", alt.Tooltip(f"{x}:Q", format=".0%"), "plays:Q"])
            .properties(height=220))


def auc(actual, predicted):
    """AUC = chance a random skip got a higher predicted score than a random non-skip.
    0.5 = guessing, 1.0 = perfect."""
    actual = pd.Series(actual).reset_index(drop=True)
    ranks = pd.Series(predicted).reset_index(drop=True).rank()
    n_skip = int(actual.sum())
    n_keep = len(actual) - n_skip
    return (ranks[actual == 1].sum() - n_skip * (n_skip + 1) / 2) / (n_skip * n_keep)


def prediction_section():
    st.subheader("🔮 Skip prediction: can we guess a skip before it happens?")
    st.caption("For each new play, a model predicts the chance of a skip from the listener's earlier "
               "behavior in the stream. It is compared with a baseline that only knows the context "
               "(source, device, genre, position in session).")
    try:
        preds = q("""SELECT event_ts, actual_skipped::int AS actual, p_skip_full, p_skip_baseline
                     FROM skip_predictions WHERE event_ts > now() - interval '15 minutes'""")
        training = q("SELECT * FROM model_training ORDER BY trained_at DESC LIMIT 1")
    except Exception:
        preds, training = pd.DataFrame(), pd.DataFrame()
    if len(preds) < 50 or preds["actual"].nunique() < 2:
        st.info("Waiting for predictions. The model trains once 1,000 events are stored, "
                "then scores every new event.")
        return

    auc_full = auc(preds["actual"], preds["p_skip_full"])
    auc_base = auc(preds["actual"], preds["p_skip_baseline"])
    accuracy = ((preds["p_skip_full"] >= 0.5).astype(int) == preds["actual"]).mean()
    naive = 1 - preds["actual"].mean()   # accuracy of always guessing "no skip"

    c = st.columns(4)
    c[0].metric("AUC with listener history", f"{auc_full:.3f}", f"{auc_full - auc_base:+.3f} vs. baseline",
                help="How well the model ranks skips above non-skips. 0.5 = guessing, 1.0 = perfect.")
    c[1].metric("AUC baseline (no history)", f"{auc_base:.3f}")
    c[2].metric("Accuracy", f"{accuracy:.1%}", f"{(accuracy - naive) * 100:+.1f} pts vs. always 'no skip'")
    c[3].metric("Plays scored (15 min)", f"{len(preds):,}")

    left, right = st.columns(2)

    # Calibration: group predictions into 10% buckets and compare with what really happened
    preds["bucket"] = (preds["p_skip_full"] * 10).clip(upper=9.999).astype(int)
    cal = (preds.groupby("bucket")
           .agg(predicted=("p_skip_full", "mean"), actual=("actual", "mean"), plays=("actual", "size"))
           .reset_index())
    cal = cal[cal["plays"] >= 10]
    diagonal = alt.Chart(pd.DataFrame({"x": [0, 1], "y": [0, 1]})).mark_line(
        color="#9aa0a6", strokeDash=[4, 4]).encode(x="x:Q", y="y:Q")
    points = alt.Chart(cal).mark_line(color=ACCENT, strokeWidth=2, point=alt.OverlayMarkDef(size=60, color=ACCENT)).encode(
        x=alt.X("predicted:Q", title="predicted chance of skip", scale=alt.Scale(domain=[0, 1]),
                axis=alt.Axis(format=".0%")),
        y=alt.Y("actual:Q", title="actual skip rate", scale=alt.Scale(domain=[0, 1]),
                axis=alt.Axis(format=".0%")),
        tooltip=[alt.Tooltip("predicted:Q", format=".0%"), alt.Tooltip("actual:Q", format=".0%"), "plays"])
    left.altair_chart((diagonal + points).properties(
        title="Calibration: when the model says X%, do about X% skip? (dashed = perfect)", height=260),
        width="stretch")

    # AUC per minute for both models
    preds["minute"] = pd.to_datetime(preds["event_ts"], utc=True).dt.floor("min")
    per_minute = []
    for minute, g in preds.groupby("minute"):
        if len(g) >= 30 and g["actual"].nunique() == 2:
            per_minute.append({"minute": minute, "model": "with listener history",
                               "AUC": auc(g["actual"], g["p_skip_full"])})
            per_minute.append({"minute": minute, "model": "baseline (no history)",
                               "AUC": auc(g["actual"], g["p_skip_baseline"])})
    if per_minute:
        pm = pd.DataFrame(per_minute)
        pm["minute"] = pm["minute"].dt.tz_convert("US/Eastern").dt.tz_localize(None)
        right.altair_chart(
            alt.Chart(pm, title="AUC per minute (higher = better)")
            .mark_line(strokeWidth=2, point=True)
            .encode(x=alt.X("minute:T", title=None, axis=alt.Axis(format="%H:%M")),
                    y=alt.Y("AUC:Q", scale=alt.Scale(domain=[0.5, 1])),
                    color=alt.Color("model:N", title=None, legend=alt.Legend(orient="bottom"),
                                    scale=alt.Scale(domain=["with listener history", "baseline (no history)"],
                                                    range=[ACCENT, "#9aa0a6"])),
                    tooltip=[alt.Tooltip("minute:T", format="%H:%M"), "model",
                             alt.Tooltip("AUC:Q", format=".3f")])
            .properties(height=260),
            width="stretch")

    if len(training):
        t = training.iloc[0]
        st.caption(f"Model retrains every 5 minutes. Last training: {int(t['train_rows']):,} events, "
                   f"holdout AUC {t['holdout_auc_full']:.3f} with history vs "
                   f"{t['holdout_auc_baseline']:.3f} baseline.")


st.title("🎧 SkipStream")
st.caption("Live music-listening events → Kafka → Postgres → this page. "
           "Which genres are losing listeners right now?")


@st.fragment(run_every=REFRESH)   # re-run this whole section every 5 seconds
def live():
    # ---------- live or snapshot? ----------
    try:
        set_reference_time()
    except Exception as e:
        st.error(f"Can't reach the database: {e}")
        return
    if not REF["live"] and REF["ts"] is not None:
        shown = REF["ts"].tz_convert("US/Eastern").strftime("%b %d, %I:%M %p ET")
        st.info(f"⏸️ The pipeline is paused. Showing a snapshot of the last recorded data "
                f"(up to {shown}). A demo video of it running live is linked in the README.")

    # ---------- summary numbers ----------
    try:
        k = q("""
            SELECT
              count(*) FILTER (WHERE event_ts > now() - interval '5 minutes') AS plays,
              count(DISTINCT user_id) FILTER (WHERE event_ts > now() - interval '5 minutes') AS listeners,
              (avg(skipped::int) FILTER (WHERE event_ts > now() - interval '5 minutes'))::float AS skip_rate,
              (avg(skipped::int) FILTER (WHERE event_ts <= now() - interval '5 minutes'))::float AS prev_skip_rate,
              (avg(ms_played) FILTER (WHERE event_ts > now() - interval '5 minutes') / 60000.0)::float AS avg_minutes,
              (avg((ms_played < 30000)::int) FILTER (WHERE skipped
                   AND event_ts > now() - interval '5 minutes'))::float AS early_skip_share,
              (SELECT count(*) FROM listening_events) AS total_events
            FROM listening_events
            WHERE event_ts > now() - interval '10 minutes'
        """).iloc[0]
    except Exception as e:
        st.error(f"Can't reach the database: {e}")
        return

    # ---------- alert banner (derived result from step 5) ----------
    alerts = q("""SELECT window_start, genre, plays, skip_rate, baseline_rate, z_score, message
                  FROM skip_alerts WHERE window_start > now() - interval '30 minutes'
                  ORDER BY window_start DESC""")
    recent = alerts[alerts["window_start"] > REF["ts"] - pd.Timedelta(minutes=2)] if REF["ts"] is not None else alerts.iloc[0:0]
    if len(recent):
        for msg in recent["message"].unique():
            st.error(f"**Skip spike detected:** {msg}", icon="🚨")
    else:
        st.success("No genre skip spikes in the last 2 minutes", icon="✅")

    pct = lambda v: "–" if pd.isna(v) else f"{v:.1%}"
    c = st.columns(6)
    c[0].metric("Total events stored", f"{int(k.total_events):,}")
    c[1].metric("Plays (last 5 min)", f"{int(k.plays):,}")
    c[2].metric("Active listeners (5 min)", f"{int(k.listeners):,}")
    delta = None if pd.isna(k.skip_rate) or pd.isna(k.prev_skip_rate) \
        else f"{(k.skip_rate - k.prev_skip_rate) * 100:+.1f} pts"
    c[3].metric("Skip rate (5 min)", pct(k.skip_rate), delta, delta_color="inverse",
                help="Share of plays skipped before the track ended. Change is vs. the 5 minutes before.")
    c[4].metric("Avg minutes per play", "–" if pd.isna(k.avg_minutes) else f"{k.avg_minutes:.2f}")
    c[5].metric("Skips in first 30s", pct(k.early_skip_share),
                help="Of all skips, how many happened in the first 30 seconds")

    # ---------- chart 1: heatmap of the derived per-minute table ----------
    heat = q("""SELECT window_start, genre, plays, skips, skips::float / plays AS skip_rate
                FROM genre_minute_stats WHERE window_start > now() - interval '15 minutes'""")
    if len(heat):
        heat["minute"] = (pd.to_datetime(heat["window_start"], utc=True)
                          .dt.tz_convert("US/Eastern").dt.strftime("%H:%M"))
        st.altair_chart(
            alt.Chart(heat, title="Skip rate by genre, per minute (from the stream-processing consumer)")
            .mark_rect(stroke="white", strokeWidth=2)
            .encode(x=alt.X("minute:O", title="Minute (ET)"),
                    y=alt.Y("genre:N", title=None),
                    color=alt.Color("skip_rate:Q", title="Skip rate",
                                    scale=alt.Scale(scheme="blues", domain=[0, 1]),
                                    legend=alt.Legend(format=".0%")),
                    tooltip=["genre", "minute", "plays", "skips",
                             alt.Tooltip("skip_rate:Q", format=".0%")])
            .properties(height=330),
            width="stretch")

    left, right = st.columns(2)

    # ---------- chart 2: throughput ----------
    tp = q("""SELECT to_timestamp(floor(extract(epoch FROM event_ts) / 10) * 10) AS bucket,
                     count(*) AS events
              FROM listening_events WHERE event_ts > now() - interval '10 minutes'
              GROUP BY 1 ORDER BY 1""")
    if len(tp) > 1:
        tp = tp.iloc[:-1]   # drop the 10-second bucket that is still filling up
        left.altair_chart(
            alt.Chart(tp, title="Events per 10 seconds (pipeline throughput)")
            .mark_line(color=ACCENT, strokeWidth=2, point=True)
            .encode(x=alt.X("bucket:T", title=None), y=alt.Y("events:Q", title="events"),
                    tooltip=[alt.Tooltip("bucket:T", format="%H:%M:%S"), "events"])
            .properties(height=220),
            width="stretch")

    # ---------- chart 3: when do skips happen? ----------
    hist = q("""SELECT least(floor(ms_played / 5000.0) * 5, 120)::int AS seconds, count(*) AS skips
                FROM listening_events
                WHERE skipped AND event_ts > now() - interval '15 minutes'
                GROUP BY 1 ORDER BY 1""")
    if len(hist):
        right.altair_chart(
            alt.Chart(hist, title="Seconds listened before skipping (last 15 min)")
            .mark_bar(color=ACCENT, cornerRadiusEnd=4)
            .encode(x=alt.X("seconds:O", title="seconds played (5s bins, 120 = 120+)"),
                    y=alt.Y("skips:Q", title="skips"), tooltip=["seconds", "skips"])
            .properties(height=220),
            width="stretch")

    # ---------- charts 4 & 5: skip rate by source and by device ----------
    def by(col):
        return q(f"""SELECT {col}, count(*) AS plays, avg(skipped::int)::float AS skip_rate
                     FROM listening_events WHERE event_ts > now() - interval '15 minutes'
                     GROUP BY 1""")

    left, right = st.columns(2)
    src, dev = by("source"), by("device")
    if len(src):
        left.altair_chart(bar(src, "skip_rate", "source", "Skip rate by how the track was started"),
                          width="stretch")
    if len(dev):
        right.altair_chart(bar(dev, "skip_rate", "device", "Skip rate by device"),
                           width="stretch")

    # ---------- additional functionality: skip prediction ----------
    prediction_section()

    # ---------- tables ----------
    left, right = st.columns(2)
    left.subheader("Alert log (last 30 min)")
    if len(alerts):
        left.dataframe(alerts[["window_start", "genre", "plays", "skip_rate", "baseline_rate", "z_score"]]
                       .style.format({"skip_rate": "{:.0%}", "baseline_rate": "{:.0%}", "z_score": "{:.1f}"}),
                       hide_index=True, width="stretch")
    else:
        left.caption("No alerts yet. A bad recommendation push happens every 4 minutes.")
    right.subheader("Latest events")
    right.dataframe(q("""SELECT event_ts, user_id, genre, source, device, country,
                                round(ms_played / 1000.0) AS seconds_played, skipped
                         FROM listening_events ORDER BY event_ts DESC LIMIT 12"""),
                    hide_index=True, width="stretch")
    st.caption(f"Auto-refreshes every {REFRESH}.")


live()