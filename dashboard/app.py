"""Twitch Pulse dashboard. Reads only from the dbt marts (and one staging view)."""

from __future__ import annotations

import os

import pandas as pd
import plotly.express as px
import streamlit as st
from sqlalchemy import create_engine, text
from sqlalchemy.exc import OperationalError, ProgrammingError

DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql+psycopg://twitch:twitch@localhost:5432/twitch"
)
FOCUS_GAMES = ["Teamfight Tactics", "League of Legends"]

st.set_page_config(page_title="Twitch Pulse", layout="wide")


@st.cache_resource
def get_engine():
    return create_engine(DATABASE_URL, pool_pre_ping=True)


@st.cache_data(ttl=60)
def query(sql: str, **params) -> pd.DataFrame:
    with get_engine().connect() as conn:
        return pd.read_sql(text(sql), conn, params=params)


def safe_query(sql: str, **params) -> pd.DataFrame | None:
    """None if the tables don't exist yet (dbt hasn't run) or the DB is unreachable."""
    try:
        return query(sql, **params)
    except (ProgrammingError, OperationalError):
        return None


st.title("Twitch Pulse")
st.caption("Live Twitch viewership, polled every few minutes → Kafka → Postgres → dbt.")

latest = safe_query("select max(polled_at) as polled_at from marts.fct_game_snapshots")
if latest is None or latest.empty or pd.isna(latest.loc[0, "polled_at"]):
    st.info(
        "No data yet. The poller takes a snapshot every 5 minutes and dbt rebuilds the "
        "models every 10 minutes, so the first numbers show up about 15 minutes after "
        "`docker compose up`. Refresh this page to check again."
    )
    st.stop()

latest_at = latest.loc[0, "polled_at"]
now_games = query(
    """
    select game_name, total_viewers, live_channels, viewers_per_channel,
           top_channel, top_channel_viewers, top_channel_share
    from marts.fct_game_snapshots
    where polled_at = :latest
    order by total_viewers desc
    """,
    latest=latest_at,
)

age_minutes = (pd.Timestamp.now(tz="UTC") - pd.Timestamp(latest_at)).total_seconds() / 60
c1, c2, c3, c4 = st.columns(4)
c1.metric("Viewers (tracked streams)", f"{now_games.total_viewers.sum():,}")
c2.metric("Live channels", f"{now_games.live_channels.sum():,}")
c3.metric("Games", f"{len(now_games):,}")
c4.metric("Last snapshot", f"{age_minutes:.0f} min ago")

live_tab, trends_tab, niche_tab, health_tab = st.tabs(
    ["Live now", "Trends", "Where to stream", "Pipeline health"]
)

# --- Live now ---------------------------------------------------------------------
with live_tab:
    top = now_games.head(15).sort_values("total_viewers")
    fig = px.bar(
        top,
        x="total_viewers",
        y="game_name",
        orientation="h",
        hover_data=["live_channels", "top_channel"],
        labels={"total_viewers": "Viewers", "game_name": ""},
        title="Most-watched games right now",
    )
    st.plotly_chart(fig, use_container_width=True)

    channels = safe_query(
        """
        select user_name as channel, game_name as game, viewer_count as viewers,
               minutes_live, language, title
        from staging.stg_stream_snapshots
        where polled_at = :latest
        order by viewer_count desc
        limit 25
        """,
        latest=latest_at,
    )
    if channels is not None:
        st.subheader("Top channels")
        st.dataframe(channels, hide_index=True, use_container_width=True)

# --- Trends -----------------------------------------------------------------------
with trends_tab:
    days = st.slider("Days of history", 1, 30, 3)
    hourly = query(
        """
        select polled_hour, game_name, avg_viewers, peak_viewers, avg_channels
        from marts.mart_game_hourly
        where polled_hour >= now() - make_interval(days => :days)
        """,
        days=days,
    )
    ranking = hourly.groupby("game_name").avg_viewers.mean().sort_values(ascending=False)
    defaults = [g for g in FOCUS_GAMES if g in ranking.index] or list(ranking.index[:3])
    games = st.multiselect("Games", list(ranking.index), default=defaults)

    if games:
        shown = hourly[hourly.game_name.isin(games)].sort_values("polled_hour")
        fig = px.line(
            shown,
            x="polled_hour",
            y="avg_viewers",
            color="game_name",
            labels={"polled_hour": "", "avg_viewers": "Avg viewers", "game_name": "Game"},
            title="Average viewers per hour",
        )
        st.plotly_chart(fig, use_container_width=True)

        fig = px.line(
            shown,
            x="polled_hour",
            y="avg_channels",
            color="game_name",
            labels={"polled_hour": "", "avg_channels": "Live channels", "game_name": "Game"},
            title="Live channels per hour",
        )
        st.plotly_chart(fig, use_container_width=True)

# --- Where to stream --------------------------------------------------------------
with niche_tab:
    st.markdown(
        "Games with many viewers but few channels have **unmet demand**: a new streamer "
        "there competes with fewer people for each viewer. Last 24 hours."
    )
    niche = query(
        """
        select game_name,
               round(avg(avg_viewers))::int  as avg_viewers,
               round(avg(avg_channels))::int as avg_channels
        from marts.mart_game_hourly
        where polled_hour >= now() - interval '24 hours'
        group by game_name
        having avg(avg_channels) >= 5
        """
    )
    if niche.empty:
        st.info("Not enough data for the last 24 hours yet.")
    else:
        niche["viewers_per_channel"] = (niche.avg_viewers / niche.avg_channels).round(1)
        fig = px.scatter(
            niche,
            x="avg_channels",
            y="avg_viewers",
            hover_name="game_name",
            size="viewers_per_channel",
            log_x=True,
            log_y=True,
            labels={"avg_channels": "Live channels", "avg_viewers": "Viewers"},
            title="Viewers vs channels (bigger dot = more viewers per channel)",
        )
        st.plotly_chart(fig, use_container_width=True)
        st.dataframe(
            niche.sort_values("viewers_per_channel", ascending=False).head(20),
            hide_index=True,
            use_container_width=True,
        )

# --- Pipeline health --------------------------------------------------------------
with health_tab:
    health = safe_query(
        """
        select polled_at, status, streams_published, rows_loaded, missing_rows,
               pages_fetched, duplicates_dropped, poll_seconds, error
        from marts.mart_pipeline_health
        order by polled_at desc
        limit 200
        """
    )
    if health is None or health.empty:
        st.info("No poll runs recorded yet.")
    else:
        h1, h2, h3 = st.columns(3)
        h1.metric("Polls recorded", len(health))
        h2.metric("Non-success polls", int((health.status != "success").sum()))
        h3.metric("Rows missing (all polls)", int(health.missing_rows.sum()))
        fig = px.line(
            health.sort_values("polled_at"),
            x="polled_at",
            y=["streams_published", "rows_loaded"],
            labels={"polled_at": "", "value": "Rows", "variable": ""},
            title="Published vs loaded per snapshot",
        )
        st.plotly_chart(fig, use_container_width=True)
        st.dataframe(health, hide_index=True, use_container_width=True)
