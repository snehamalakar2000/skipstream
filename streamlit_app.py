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

def q(sql):
    """Run a SQL query and return the result as a pandas table."""
    with get_engine().connect() as conn:
        return pd.read_sql(text(sql), conn)


def bar(df, x, y, title):
    return (alt.Chart(df, title=title)
            .mark_bar(color=ACCENT, cornerRadiusEnd=4)
            .encode(x=alt.X(f"{x}:Q", title=None, axis=alt.Axis(format=".0%")),
                    y=alt.Y(f"{y}:N", sort="-x", title=None),
                    tooltip=[f"{y}:N", alt.Tooltip(f"{x}:Q", format=".0%"), "plays:Q"])
            .properties(height=220))


st.title("🎧 SkipStream")
st.caption("Live music-listening events → Kafka → Postgres → this page. "
           "Which genres are losing listeners right now?")


@st.fragment(run_every=REFRESH)   # re-run this whole section every 5 seconds
def live():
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
    recent = alerts[alerts["window_start"] > pd.Timestamp.now(tz="UTC") - pd.Timedelta(minutes=2)]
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