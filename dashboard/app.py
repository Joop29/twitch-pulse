"""Twitch Pulse dashboard. Reads only from the dbt marts (and one staging view)."""

from __future__ import annotations

import html
import os
import re

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from sqlalchemy import create_engine, text
from sqlalchemy.exc import OperationalError, ProgrammingError

DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql+psycopg://twitch:twitch@localhost:5432/twitch"
)
FOCUS_GAMES = ["Teamfight Tactics", "League of Legends"]

# --- Palette ----------------------------------------------------------------------
# Dark-mode steps of a CVD-validated categorical palette. Series colors are assigned
# in this fixed order and follow the game, never its rank.
PAGE = "#0d0d0d"
SURFACE = "#1a1a19"
INK = "#f0efec"
INK_2 = "#c3c2b7"
MUTED = "#898781"
GRID = "#2c2c2a"
AXIS = "#383835"
ACCENT = "#9085e9"
LIVE = "#e66767"
SERIES = ["#3987e5", "#d95926", "#199e70", "#c98500", "#d55181", "#0ca30c", "#9085e9", "#e66767"]
STATUS = {  # color, icon, label: status never relies on color alone
    "success": ("#0ca30c", "✓", "Success"),
    "partial": ("#fab219", "!", "Partial"),
    "failed": ("#d03b3b", "✕", "Failed"),
}

SAFE_LOGIN = re.compile(r"^[a-z0-9_]{1,25}$")
THUMB_PREFIX = "https://static-cdn.jtvnw.net/"
CHART_CONFIG = {"displayModeBar": False}

st.set_page_config(page_title="Twitch Pulse", page_icon="📡", layout="wide")

st.markdown(
    f"""
<style>
.block-container {{ padding-top: 2.2rem; max-width: 1400px; }}
h2, h3 {{ letter-spacing: -0.01em; }}

.tp-hero {{ display: flex; align-items: center; gap: 14px; flex-wrap: wrap; }}
.tp-hero h1 {{ font-size: 2.3rem; font-weight: 800; margin: 0; padding: 0; letter-spacing: -0.03em; }}
.tp-hero h1 span {{ color: {ACCENT}; }}
.tp-live {{
  display: inline-flex; align-items: center; gap: 7px; padding: 4px 11px; border-radius: 999px;
  font-size: .72rem; font-weight: 700; letter-spacing: .08em; text-transform: uppercase;
  color: {INK}; background: rgba(230,103,103,.14); border: 1px solid rgba(230,103,103,.45);
}}
.tp-dot {{ width: 8px; height: 8px; border-radius: 50%; background: {LIVE}; animation: tp-pulse 1.8s infinite; }}
@keyframes tp-pulse {{
  0% {{ box-shadow: 0 0 0 0 rgba(230,103,103,.65); }}
  70% {{ box-shadow: 0 0 0 9px rgba(230,103,103,0); }}
  100% {{ box-shadow: 0 0 0 0 rgba(230,103,103,0); }}
}}
@media (prefers-reduced-motion: reduce) {{ .tp-dot {{ animation: none; }} }}
.tp-sub {{ color: {MUTED}; margin: 6px 0 22px; font-size: .95rem; }}

.tp-kpis {{ display: grid; grid-template-columns: repeat(4, minmax(0, 1fr)); gap: 12px; margin-bottom: 8px; }}
@media (max-width: 900px) {{ .tp-kpis {{ grid-template-columns: repeat(2, minmax(0, 1fr)); }} }}
.tp-kpi {{
  background: linear-gradient(160deg, rgba(144,133,233,.10), rgba(144,133,233,0) 55%), {SURFACE};
  border: 1px solid rgba(255,255,255,.08); border-radius: 14px; padding: 16px 18px;
}}
.tp-kpi .label {{ color: {MUTED}; font-size: .74rem; font-weight: 600; letter-spacing: .07em; text-transform: uppercase; }}
.tp-kpi .value {{
  color: {INK}; font-size: 1.95rem; font-weight: 800; margin-top: 4px; letter-spacing: -0.02em;
  white-space: nowrap; overflow: hidden; text-overflow: ellipsis;
}}
.tp-kpi .note {{ color: {INK_2}; font-size: .8rem; margin-top: 2px; }}

.tp-section {{ display: flex; align-items: baseline; justify-content: space-between; margin: 18px 0 12px; }}
.tp-section h3 {{ margin: 0; padding: 0; font-size: 1.15rem; font-weight: 700; }}
.tp-section span {{ color: {MUTED}; font-size: .82rem; }}

.tp-grid {{ display: grid; grid-template-columns: repeat(auto-fill, minmax(230px, 1fr)); gap: 14px; }}
a.tp-card {{
  display: block; overflow: hidden; border-radius: 14px; background: {SURFACE};
  border: 1px solid rgba(255,255,255,.08); text-decoration: none !important; color: inherit !important;
  transition: transform .15s ease, border-color .15s ease, box-shadow .15s ease;
}}
a.tp-card:hover {{ transform: translateY(-3px); border-color: {ACCENT}; box-shadow: 0 10px 28px rgba(144,133,233,.18); }}
a.tp-card:focus-visible {{ outline: 2px solid {ACCENT}; outline-offset: 2px; }}
.tp-thumb {{ position: relative; aspect-ratio: 16 / 9; background: linear-gradient(135deg, #2b2547, {SURFACE}); }}
.tp-thumb img {{ width: 100%; height: 100%; object-fit: cover; display: block; }}
.tp-placeholder {{ display: flex; height: 100%; align-items: center; justify-content: center; color: {MUTED}; font-size: .8rem; }}
.tp-badge {{
  position: absolute; padding: 2px 8px; border-radius: 6px; font-size: .74rem; font-weight: 700;
  color: {INK}; background: rgba(13,13,13,.82);
}}
.tp-rank {{ top: 8px; left: 8px; }}
.tp-viewers {{ bottom: 8px; left: 8px; display: inline-flex; align-items: center; gap: 6px; }}
.tp-viewers::before {{ content: ""; width: 7px; height: 7px; border-radius: 50%; background: {LIVE}; }}
.tp-uptime {{ bottom: 8px; right: 8px; font-weight: 600; color: {INK_2}; }}
.tp-body {{ padding: 10px 12px 12px; }}
.tp-name {{ display: flex; justify-content: space-between; gap: 8px; color: {INK}; font-weight: 700; font-size: .95rem; }}
.tp-name .go {{ color: {ACCENT}; font-size: .78rem; font-weight: 600; white-space: nowrap; }}
.tp-game {{ color: {ACCENT}; font-size: .8rem; margin-top: 2px; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }}
.tp-title {{ color: {INK_2}; font-size: .8rem; margin-top: 6px; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }}

.stTabs [data-baseweb="tab-list"] {{ gap: 6px; }}
.stTabs [data-baseweb="tab"] {{ padding: 8px 14px; border-radius: 8px 8px 0 0; font-weight: 600; }}
</style>
""",
    unsafe_allow_html=True,
)


# --- Data access ------------------------------------------------------------------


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


# --- Formatting helpers -------------------------------------------------------------


def short(n: float) -> str:
    n = float(n)
    for div, suffix in ((1e6, "M"), (1e3, "K")):
        if abs(n) >= div:
            return f"{n / div:.1f}".rstrip("0").rstrip(".") + suffix
    return f"{n:,.0f}"


def uptime(minutes) -> str:
    if pd.isna(minutes):
        return ""
    h, m = divmod(int(minutes), 60)
    return f"{h}h {m:02d}m" if h else f"{m}m"


def style_fig(fig: go.Figure, height: int = 420) -> go.Figure:
    title = fig.layout.title.text or ""  # an empty title object renders as "undefined"
    fig.update_layout(
        height=height,
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=dict(family="system-ui, -apple-system, Segoe UI, sans-serif", color=INK_2, size=13),
        title=dict(text=title, font=dict(color=INK, size=15), x=0, xanchor="left", pad=dict(b=8)),
        margin=dict(l=8, r=8, t=48 if title else 12, b=8),
        hoverlabel=dict(bgcolor=SURFACE, bordercolor=AXIS, font=dict(color=INK, size=13)),
        legend=dict(
            orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1,
            title_text="", font=dict(color=INK_2),
        ),
    )
    axis = dict(
        gridcolor=GRID, linecolor=AXIS, zeroline=False, tickfont=dict(color=MUTED),
        title_font=dict(color=MUTED),
    )
    fig.update_xaxes(**axis)
    fig.update_yaxes(**axis)
    return fig


def section(title: str, note: str = "") -> None:
    st.markdown(
        f'<div class="tp-section"><h3>{html.escape(title)}</h3><span>{html.escape(note)}</span></div>',
        unsafe_allow_html=True,
    )


def channel_card(rank: int, row) -> str:
    """One clickable channel card. Every value from Twitch is escaped before rendering."""
    login = str(row.user_login or "")
    if not SAFE_LOGIN.match(login):
        return ""
    url = f"https://www.twitch.tv/{login}"
    thumb = row.thumbnail_url if isinstance(row.thumbnail_url, str) else ""
    if row.is_mature:
        media = '<div class="tp-placeholder">Mature stream: preview hidden</div>'
    elif thumb.startswith(THUMB_PREFIX):
        media = (
            f'<img src="{html.escape(thumb)}" alt="" loading="lazy" referrerpolicy="no-referrer">'
        )
    else:
        media = '<div class="tp-placeholder">No preview</div>'
    return f"""
<a class="tp-card" href="{url}" target="_blank" rel="noopener noreferrer"
   title="Open {html.escape(row.user_name)} on Twitch">
  <div class="tp-thumb">
    {media}
    <span class="tp-badge tp-rank">#{rank}</span>
    <span class="tp-badge tp-viewers">{short(row.viewer_count)} watching</span>
    <span class="tp-badge tp-uptime">{uptime(row.minutes_live)}</span>
  </div>
  <div class="tp-body">
    <div class="tp-name">{html.escape(row.user_name)}<span class="go">Watch ↗</span></div>
    <div class="tp-game">{html.escape(row.game_name)}</div>
    <div class="tp-title">{html.escape(row.title or "")}</div>
  </div>
</a>"""


# --- Header -------------------------------------------------------------------------

st.markdown(
    """
<div class="tp-hero">
  <h1>Twitch <span>Pulse</span></h1>
  <span class="tp-live"><span class="tp-dot"></span>Live</span>
</div>
<p class="tp-sub">What the world is watching, snapshotted every 5 minutes
· Twitch API → Kafka → Postgres → dbt</p>
""",
    unsafe_allow_html=True,
)

latest = safe_query("select max(polled_at) as polled_at from marts.fct_game_snapshots")
if latest is None or latest.empty or pd.isna(latest.loc[0, "polled_at"]):
    st.info(
        "No data yet. The poller takes a snapshot every 5 minutes and dbt rebuilds the "
        "models right after, so the first numbers show up within about 10 minutes of "
        "`docker compose up`. Refresh this page to check again."
    )
    st.stop()

latest_at = latest.loc[0, "polled_at"]
now_games = query(
    """
    select game_name, total_viewers, live_channels, viewers_per_channel,
           top_channel, top_channel_url, top_channel_viewers, top_channel_share
    from marts.fct_game_snapshots
    where polled_at = :latest
    order by total_viewers desc
    """,
    latest=latest_at,
)

age_minutes = (pd.Timestamp.now(tz="UTC") - pd.Timestamp(latest_at)).total_seconds() / 60
top_game = now_games.iloc[0]
kpis = [
    ("Watching now", short(now_games.total_viewers.sum()), "across tracked streams"),
    ("Live channels", f"{now_games.live_channels.sum():,}", "with 25+ viewers"),
    ("#1 game", html.escape(str(top_game.game_name)), f"{short(top_game.total_viewers)} viewers"),
    ("Last snapshot", f"{age_minutes:.0f} min ago", pd.Timestamp(latest_at).strftime("%H:%M UTC")),
]
st.markdown(
    '<div class="tp-kpis">'
    + "".join(
        f'<div class="tp-kpi"><div class="label">{label}</div>'
        f'<div class="value">{value}</div><div class="note">{note}</div></div>'
        for label, value, note in kpis
    )
    + "</div>",
    unsafe_allow_html=True,
)

live_tab, trends_tab, niche_tab, health_tab = st.tabs(
    ["🔴  Live now", "📈  Trends", "🎯  Where to stream", "🩺  Pipeline health"]
)

# --- Live now -----------------------------------------------------------------------
with live_tab:
    channels = safe_query(
        """
        select user_login, user_name, channel_url, thumbnail_url, is_mature, game_name,
               title, viewer_count, minutes_live, language
        from staging.stg_stream_snapshots
        where polled_at = :latest
        order by viewer_count desc
        limit 100
        """,
        latest=latest_at,
    )
    if channels is not None and not channels.empty:
        section("Top channels right now", "Click a card to open the stream on Twitch")
        cards = "".join(channel_card(i + 1, row) for i, row in enumerate(channels.head(12).itertuples()))
        st.markdown(f'<div class="tp-grid">{cards}</div>', unsafe_allow_html=True)

        with st.expander("Show the top 100 channels"):
            table = channels.assign(uptime=channels.minutes_live.map(uptime))[
                ["channel_url", "user_name", "game_name", "viewer_count", "uptime", "language", "title"]
            ]
            st.dataframe(
                table,
                hide_index=True,
                use_container_width=True,
                column_config={
                    "channel_url": st.column_config.LinkColumn(
                        "Channel", display_text=r"https://www\.twitch\.tv/(.*)", width="medium"
                    ),
                    "user_name": None,
                    "game_name": "Game",
                    "viewer_count": st.column_config.NumberColumn("Viewers", format="%d"),
                    "uptime": "Live for",
                    "language": "Lang",
                    "title": "Title",
                },
            )

    section("Most-watched games", "Hover a bar for details")
    top = now_games.head(15).iloc[::-1]
    fig = go.Figure(
        go.Bar(
            x=top.total_viewers,
            y=top.game_name,
            orientation="h",
            marker=dict(color=ACCENT, line=dict(width=0)),
            text=[short(v) for v in top.total_viewers],
            textposition="outside",
            textfont=dict(color=INK_2),
            cliponaxis=False,
            customdata=top[["live_channels", "top_channel"]],
            hovertemplate=(
                "<b>%{y}</b><br>%{x:,} viewers<br>%{customdata[0]:,} live channels"
                "<br>Biggest: %{customdata[1]}<extra></extra>"
            ),
        )
    )
    fig.update_layout(barcornerradius=4, bargap=0.28)
    style_fig(fig, height=520)
    # leave room past the longest bar for its value label
    fig.update_xaxes(showgrid=True, showticklabels=False, title="",
                     range=[0, float(top.total_viewers.max()) * 1.12])
    fig.update_yaxes(showgrid=False, tickfont=dict(color=INK_2))
    st.plotly_chart(fig, use_container_width=True, config=CHART_CONFIG)

    games_table = now_games.head(30)[
        ["game_name", "total_viewers", "live_channels", "viewers_per_channel", "top_channel_url"]
    ]
    st.dataframe(
        games_table,
        hide_index=True,
        use_container_width=True,
        column_config={
            "game_name": "Game",
            "total_viewers": st.column_config.NumberColumn("Viewers", format="%d"),
            "live_channels": st.column_config.NumberColumn("Channels", format="%d"),
            "viewers_per_channel": st.column_config.NumberColumn("Viewers / channel", format="%.0f"),
            "top_channel_url": st.column_config.LinkColumn(
                "Biggest channel", display_text=r"https://www\.twitch\.tv/(.*)"
            ),
        },
    )

# --- Trends -------------------------------------------------------------------------
with trends_tab:
    left, right = st.columns([1, 3])
    with left:
        days = st.select_slider("History", options=[1, 3, 7, 14, 30], value=3,
                                format_func=lambda d: f"{d} day{'s' if d > 1 else ''}")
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
    with right:
        games = st.multiselect(
            "Games (up to 8)", list(ranking.index), default=defaults, max_selections=len(SERIES)
        )

    if not games:
        st.info("Pick at least one game.")
    else:
        # Color follows the game (its position in the selection), never its rank.
        colors = {g: SERIES[i] for i, g in enumerate(games)}
        shown = hourly[hourly.game_name.isin(games)].sort_values("polled_hour")

        for metric, title, label in [
            ("avg_viewers", "Average viewers per hour", "Viewers"),
            ("avg_channels", "Live channels per hour", "Channels"),
        ]:
            fig = px.line(
                shown, x="polled_hour", y=metric, color="game_name",
                color_discrete_map=colors, category_orders={"game_name": games},
                labels={"polled_hour": "", metric: label, "game_name": ""}, title=title,
            )
            # With little history each line is only a few points, so show the points too.
            few_points = shown.polled_hour.nunique() <= 24
            fig.update_traces(
                line=dict(width=2),
                mode="lines+markers" if few_points else "lines",
                marker=dict(size=8, line=dict(color=PAGE, width=2)),
                hovertemplate="%{y:,.0f}",
            )
            style_fig(fig, height=380)
            fig.update_layout(hovermode="x unified")
            fig.update_xaxes(showgrid=False, showspikes=True, spikecolor=AXIS, spikethickness=1,
                             spikedash="solid", spikemode="across",
                             tickformat="%b %d\n%H:%M", hoverformat="%b %d, %H:00 UTC")
            st.plotly_chart(fig, use_container_width=True, config=CHART_CONFIG)

        if hourly.polled_hour.nunique() < 3:
            st.caption("Trends get more interesting after a day or two of collecting.")

# --- Where to stream ----------------------------------------------------------------
with niche_tab:
    st.markdown(
        "Games with **lots of viewers but few channels** have unmet demand: a new streamer "
        "there competes with fewer people for each viewer. Based on the last 24 hours."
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
        fig = go.Figure(
            go.Scatter(
                x=niche.avg_channels,
                y=niche.avg_viewers,
                mode="markers",
                text=niche.game_name,
                customdata=niche.viewers_per_channel,
                marker=dict(
                    color=ACCENT,
                    opacity=0.85,
                    size=niche.viewers_per_channel,
                    sizemode="area",
                    sizeref=2.0 * niche.viewers_per_channel.max() / (34**2),
                    sizemin=8,
                    line=dict(color=PAGE, width=2),  # ring so overlapping dots stay distinct
                ),
                hovertemplate=(
                    "<b>%{text}</b><br>%{y:,} viewers · %{x:,} channels"
                    "<br>%{customdata:,.0f} viewers per channel<extra></extra>"
                ),
            )
        )
        style_fig(fig, height=480)
        fig.update_layout(title="Viewers vs channels (bigger dot = more viewers per channel)")
        fig.update_xaxes(type="log", dtick=1, title="Live channels")  # ticks at 10, 100, 1K
        fig.update_yaxes(type="log", dtick=1, title="Viewers")
        st.plotly_chart(fig, use_container_width=True, config=CHART_CONFIG)

        best = niche.sort_values("viewers_per_channel", ascending=False).head(20)
        st.dataframe(
            best[["game_name", "viewers_per_channel", "avg_viewers", "avg_channels"]],
            hide_index=True,
            use_container_width=True,
            column_config={
                "game_name": "Game",
                "viewers_per_channel": st.column_config.ProgressColumn(
                    "Viewers per channel", format="%.0f",
                    min_value=0, max_value=float(best.viewers_per_channel.max()),
                ),
                "avg_viewers": st.column_config.NumberColumn("Avg viewers", format="%d"),
                "avg_channels": st.column_config.NumberColumn("Avg channels", format="%d"),
            },
        )

# --- Pipeline health ----------------------------------------------------------------
with health_tab:
    health = safe_query(
        """
        select polled_at, status, streams_published, rows_loaded, missing_rows,
               pages_fetched, duplicates_dropped, poll_seconds, error
        from marts.mart_pipeline_health
        order by polled_at desc
        limit 288
        """
    )
    if health is None or health.empty:
        st.info("No poll runs recorded yet.")
    else:
        bad = int((health.status != "success").sum())
        missing = int(health.missing_rows.sum())
        ok = bad == 0 and missing == 0
        color, icon, label = STATUS["success"] if ok else STATUS["partial"]
        st.markdown(
            f'<div class="tp-kpis">'
            f'<div class="tp-kpi"><div class="label">Pipeline</div>'
            f'<div class="value" style="color:{color}">{icon} {"Healthy" if ok else "Check"}</div>'
            f'<div class="note">last {len(health)} polls</div></div>'
            f'<div class="tp-kpi"><div class="label">Non-success polls</div>'
            f'<div class="value">{bad}</div><div class="note">partial or failed</div></div>'
            f'<div class="tp-kpi"><div class="label">Rows missing</div>'
            f'<div class="value">{missing}</div><div class="note">published but not loaded</div></div>'
            f'<div class="tp-kpi"><div class="label">Avg poll time</div>'
            f'<div class="value">{health.poll_seconds.astype(float).mean():.1f}s</div>'
            f'<div class="note">{health.pages_fetched.mean():.0f} API pages per poll</div></div>'
            f"</div>",
            unsafe_allow_html=True,
        )

        trend = health.sort_values("polled_at")
        fig = go.Figure()
        fig.add_scatter(x=trend.polled_at, y=trend.streams_published, name="Published",
                        line=dict(color=SERIES[0], width=2))
        fig.add_scatter(x=trend.polled_at, y=trend.rows_loaded, name="Loaded",
                        line=dict(color=SERIES[1], width=2, dash="dot"))
        style_fig(fig, height=340)
        fig.update_layout(title="Streams published vs loaded per snapshot", hovermode="x unified")
        fig.update_xaxes(showgrid=False)
        st.plotly_chart(fig, use_container_width=True, config=CHART_CONFIG)

        health = health.assign(
            status=health.status.map(lambda s: f"{STATUS[s][1]} {STATUS[s][2]}" if s in STATUS else s)
        )
        st.dataframe(
            health,
            hide_index=True,
            use_container_width=True,
            column_config={
                "polled_at": st.column_config.DatetimeColumn("Polled at", format="MMM D, HH:mm"),
                "status": "Status",
                "streams_published": st.column_config.NumberColumn("Published", format="%d"),
                "rows_loaded": st.column_config.NumberColumn("Loaded", format="%d"),
                "missing_rows": st.column_config.NumberColumn("Missing", format="%d"),
                "pages_fetched": "Pages",
                "duplicates_dropped": "Dupes dropped",
                "poll_seconds": st.column_config.NumberColumn("Seconds", format="%.1f"),
                "error": "Error",
            },
        )
