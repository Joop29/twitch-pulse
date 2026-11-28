"""Twitch Pulse dashboard. Reads only from the dbt marts (and one staging view)."""

from __future__ import annotations

import html
import json
import os
import re
import time
from datetime import UTC, datetime

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from sqlalchemy import create_engine, text
from sqlalchemy.exc import OperationalError, ProgrammingError

DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql+psycopg://twitch:twitch@localhost:5432/twitch"
)
KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
COMMANDS_TOPIC = os.environ.get("COMMANDS_TOPIC", "twitch.commands")
POLL_MINUTES = 3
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

.tp-delta {{
  position: absolute; top: 8px; right: 8px; padding: 2px 8px; border-radius: 6px;
  font-size: .74rem; font-weight: 800; color: #0b0b0b; background: #0ca30c;
}}

.tp-feed {{ display: flex; flex-direction: column; gap: 6px; }}
.tp-row {{
  display: grid; grid-template-columns: 56px 26px 1fr auto; gap: 10px; align-items: center;
  background: {SURFACE}; border: 1px solid rgba(255,255,255,.06); border-radius: 10px; padding: 8px 12px;
}}
.tp-row .time {{ color: {MUTED}; font-size: .78rem; font-variant-numeric: tabular-nums; }}
.tp-row .icon {{ font-size: 1rem; text-align: center; }}
.tp-row .what {{ color: {INK_2}; font-size: .88rem; min-width: 0; overflow: hidden; text-overflow: ellipsis; }}
.tp-row .what a {{ color: {INK} !important; font-weight: 700; text-decoration: none; }}
.tp-row .what a:hover {{ color: {ACCENT} !important; text-decoration: underline; }}
.tp-row .num {{ color: {INK}; font-weight: 700; font-size: .85rem; font-variant-numeric: tabular-nums; }}

.tp-raid {{
  display: grid; grid-template-columns: 1fr 34px 1fr auto; gap: 10px; align-items: center;
  background: {SURFACE}; border: 1px solid rgba(255,255,255,.06); border-radius: 12px; padding: 10px 14px;
}}
.tp-raid .side a {{ color: {INK} !important; font-weight: 700; text-decoration: none; }}
.tp-raid .side a:hover {{ color: {ACCENT} !important; text-decoration: underline; }}
.tp-raid .side .sub {{ color: {MUTED}; font-size: .76rem; }}
.tp-raid .arrow {{ color: {ACCENT}; font-size: 1.3rem; text-align: center; }}
.tp-raid .meta {{ text-align: right; }}
.tp-raid .meta .big {{ color: {INK}; font-weight: 800; }}
.tp-pill {{
  display: inline-block; padding: 1px 8px; border-radius: 999px; font-size: .7rem; font-weight: 700;
  letter-spacing: .04em; text-transform: uppercase; margin-top: 3px;
}}
.tp-pill.high {{ background: rgba(12,163,12,.18); color: #3fcf3f; }}
.tp-pill.medium {{ background: rgba(250,178,25,.16); color: #fab219; }}
.tp-pill.low {{ background: rgba(137,135,129,.18); color: {INK_2}; }}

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


def scalar_now(sql: str):
    """Uncached single value, for freshness checks. None on any database error."""
    try:
        with get_engine().connect() as conn:
            value = conn.execute(text(sql)).scalar()
        return pd.Timestamp(value) if value is not None else None
    except (ProgrammingError, OperationalError):
        return None


def latest_modeled_snapshot():
    return scalar_now("select max(polled_at) from marts.fct_game_snapshots")


def latest_raw_snapshot():
    return scalar_now("select max(polled_at) from raw.poll_runs")


@st.cache_resource
def get_kafka_producer():
    from confluent_kafka import Producer

    return Producer({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS, "client.id": "dashboard"})


def request_refresh() -> bool:
    """Ask the poller for a snapshot now. Same message format as twitch_pulse.messages."""
    message = {
        "schema_version": 1,
        "command": "refresh",
        "requested_by": "dashboard",
        "requested_at": datetime.now(UTC).isoformat(),
    }
    try:
        producer = get_kafka_producer()
        producer.produce(COMMANDS_TOPIC, value=json.dumps(message).encode())
        return producer.flush(5) == 0
    except Exception:  # broker down, bad config: report rather than crash the page
        return False


def run_refresh(shown_at) -> None:
    """Send a refresh command, then follow the snapshot through the pipeline."""
    raw_before = latest_raw_snapshot()
    if not request_refresh():
        st.error("Couldn't reach Kafka to request an update. Is the `redpanda` container running?")
        return
    with st.status("Asking the poller for a fresh snapshot…", expanded=True) as status:
        deadline = time.monotonic() + 120
        got_raw = False
        while time.monotonic() < deadline:
            time.sleep(2)
            if not got_raw:
                raw_now = latest_raw_snapshot()
                if raw_now is not None and (raw_before is None or raw_now > raw_before):
                    got_raw = True
                    st.write("✓ Snapshot taken from Twitch and loaded through Kafka")
                    status.update(label="Rebuilding the models with dbt…")
            modeled = latest_modeled_snapshot()
            if modeled is not None and (shown_at is None or modeled > shown_at):
                st.write("✓ Models rebuilt")
                status.update(label="Up to date", state="complete")
                st.session_state["just_refreshed"] = True
                query.clear()
                st.rerun()
        status.update(label="No new snapshot yet", state="error")
    st.warning(
        "The poller didn't take a new snapshot. It skips requests within a minute of its last "
        "poll (the data is already that fresh). Otherwise check `docker compose logs producer`."
    )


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


def twitch_link(login, name) -> str:
    """A safe <a> to a channel, or just the escaped name if the login looks wrong."""
    login = str(login or "").lower()
    label = html.escape(str(name or login))
    if not SAFE_LOGIN.match(login):
        return label
    return f'<a href="https://www.twitch.tv/{login}" target="_blank" rel="noopener noreferrer">{label}</a>'


def login_from_url(url) -> str:
    return str(url or "").rsplit("/", 1)[-1]


def channel_card(rank: int, row, delta: str = "") -> str:
    """One clickable channel card. Every value from Twitch is escaped before rendering."""
    login = str(row.user_login or "")
    if not SAFE_LOGIN.match(login):
        return ""
    url = f"https://www.twitch.tv/{login}"
    delta_badge = f'<span class="tp-delta">{html.escape(delta)}</span>' if delta else ""
    thumb = row.thumbnail_url if isinstance(row.thumbnail_url, str) else ""
    if row.is_mature:
        media = '<div class="tp-placeholder">Mature stream: preview hidden</div>'
    elif thumb.startswith(THUMB_PREFIX):
        media = (
            f'<img src="{html.escape(thumb)}" alt="" loading="lazy" referrerpolicy="no-referrer">'
        )
    else:
        media = '<div class="tp-placeholder">No preview</div>'
    card = f"""
<a class="tp-card" href="{url}" target="_blank" rel="noopener noreferrer"
   title="Open {html.escape(row.user_name)} on Twitch">
  <div class="tp-thumb">
    {media}
    <span class="tp-badge tp-rank">#{rank}</span>
    {delta_badge}
    <span class="tp-badge tp-viewers">{short(row.viewer_count)} watching</span>
    <span class="tp-badge tp-uptime">{uptime(row.minutes_live)}</span>
  </div>
  <div class="tp-body">
    <div class="tp-name">{html.escape(row.user_name)}<span class="go">Watch ↗</span></div>
    <div class="tp-game">{html.escape(row.game_name)}</div>
    <div class="tp-title">{html.escape(row.title or "")}</div>
  </div>
</a>"""
    # Markdown ends an HTML block at the first blank line (e.g. an empty badge slot) and
    # shows the rest as text, so emit each card as a single line.
    return "".join(line.strip() for line in card.splitlines())


# --- Header -------------------------------------------------------------------------

latest = safe_query("select max(polled_at) as polled_at from marts.fct_game_snapshots")
has_data = not (latest is None or latest.empty or pd.isna(latest.loc[0, "polled_at"]))
latest_at = pd.Timestamp(latest.loc[0, "polled_at"]) if has_data else None

head_left, head_right = st.columns([5, 1], vertical_alignment="center")
with head_left:
    st.markdown(
        f"""
<div class="tp-hero">
  <h1>Twitch <span>Pulse</span></h1>
  <span class="tp-live"><span class="tp-dot"></span>Live</span>
</div>
<p class="tp-sub">What the world is watching, snapshotted every {POLL_MINUTES} minutes
· Twitch API → Kafka → Postgres → dbt</p>
""",
        unsafe_allow_html=True,
    )
with head_right:
    update_clicked = st.button(
        "⟳  Update now", type="primary", use_container_width=True,
        help="Take a fresh snapshot from Twitch right now (at most once a minute).",
    )

if st.session_state.pop("just_refreshed", False):
    st.toast("Updated with a fresh snapshot", icon="✅")
if update_clicked:
    run_refresh(latest_at)


@st.fragment(run_every=30)
def auto_refresh(shown_at) -> None:
    """Every 30s, reload the page if a newer snapshot has been modeled."""
    newest = latest_modeled_snapshot()
    if newest is not None and (shown_at is None or newest > shown_at):
        query.clear()
        st.rerun(scope="app")


auto_refresh(latest_at)

if not has_data:
    st.info(
        f"No data yet. The poller takes a snapshot every {POLL_MINUTES} minutes and dbt "
        "rebuilds the models as soon as it lands. This page updates itself when the first "
        "numbers arrive, or press **Update now**."
    )
    st.stop()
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
    ("Last snapshot", f"{age_minutes:.0f} min ago",
     f"{pd.Timestamp(latest_at).strftime('%H:%M UTC')} · auto-updates every {POLL_MINUTES} min"),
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

live_tab, rising_tab, raids_tab, trends_tab, niche_tab, health_tab = st.tabs(
    ["🔴  Live now", "🚀  Rising", "🔀  Raids", "📈  Trends", "🎯  Where to stream",
     "🩺  Pipeline health"]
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

# --- Rising -------------------------------------------------------------------------
EVENT_KINDS = {
    "went_live": ("🟢", "Went live"),
    "went_offline": ("⚫", "Ended stream"),
    "game_switch": ("🔀", "Switched game"),
    "viewer_surge": ("📈", "Viewer surge"),
}


def event_row(e) -> str:
    who = twitch_link(e.user_login, e.user_name)
    game = f"<b>{html.escape(str(e.game_name))}</b>"
    if e.event_type == "went_live":
        what, num = f"{who} went live in {game}", short(e.viewers_after)
    elif e.event_type == "went_offline":
        what, num = f"{who} ended their {game} stream", short(e.viewers_before)
    elif e.event_type == "game_switch":
        prev = html.escape(str(e.prev_game_name))
        what, num = f"{who} switched from {prev} to {game}", short(e.viewers_after)
    else:
        what = f"{who} surged {short(e.viewers_before)} → {short(e.viewers_after)} in {game}"
        num = "+" + short(e.viewers_after - e.viewers_before)
    icon = EVENT_KINDS[e.event_type][0]
    when = pd.Timestamp(e.event_at).strftime("%H:%M")
    return (
        f'<div class="tp-row"><span class="time">{when}</span><span class="icon">{icon}</span>'
        f'<span class="what">{what}</span><span class="num">{num}</span></div>'
    )


with rising_tab:
    momentum = safe_query(
        """
        select user_login, user_name, channel_url, thumbnail_url, is_mature, game_name, title,
               language, minutes_live, viewers_now as viewer_count, viewers_30m_ago, gain_30m,
               gain_30m_pct, usual_viewers, previous_broadcasts, vs_usual
        from marts.mart_channel_momentum
        where viewers_30m_ago is not null
        """
    )
    if momentum is None or momentum.empty:
        st.info("Momentum needs about 30 minutes of snapshots. Check back soon.")
    else:
        mode = st.radio(
            "Rank by", ["Most viewers gained", "Fastest growth (%)"],
            horizontal=True, label_visibility="collapsed",
        )
        pool = momentum[(momentum.viewers_30m_ago >= 100) & (momentum.gain_30m > 0)]
        rising = pool.sort_values("gain_30m" if mode.startswith("Most") else "gain_30m_pct",
                                  ascending=False).head(12)
        section("Fastest-growing channels", "Change over the last 30 minutes · 100+ viewers")
        cards = "".join(
            channel_card(i + 1, r, delta=f"▲ +{short(r.gain_30m)} ({r.gain_30m_pct:+.0f}%)")
            for i, r in enumerate(rising.itertuples())
        )
        st.markdown(f'<div class="tp-grid">{cards}</div>', unsafe_allow_html=True)

        section("Way above their usual", "Viewers now vs their average over earlier broadcasts")
        above = momentum[(momentum.previous_broadcasts >= 2) & (momentum.vs_usual >= 1.5)]
        if above.empty:
            st.info(
                "Builds up over a few days: a channel needs at least 2 earlier broadcasts on "
                "record before we know what its usual audience is."
            )
        else:
            st.dataframe(
                above.sort_values("vs_usual", ascending=False).head(25)[
                    ["channel_url", "game_name", "viewer_count", "usual_viewers", "vs_usual",
                     "previous_broadcasts"]
                ],
                hide_index=True,
                use_container_width=True,
                column_config={
                    "channel_url": st.column_config.LinkColumn(
                        "Channel", display_text=r"https://www\.twitch\.tv/(.*)"
                    ),
                    "game_name": "Game",
                    "viewer_count": st.column_config.NumberColumn("Now", format="%d"),
                    "usual_viewers": st.column_config.NumberColumn("Usual", format="%d"),
                    "vs_usual": st.column_config.NumberColumn("vs usual", format="%.1fx"),
                    "previous_broadcasts": "Broadcasts on record",
                },
            )

    section("What just happened", "Events found by comparing consecutive snapshots · 500+ viewers")
    picked = st.multiselect(
        "Event types", list(EVENT_KINDS), default=list(EVENT_KINDS),
        format_func=lambda k: f"{EVENT_KINDS[k][0]} {EVENT_KINDS[k][1]}",
    )
    events = safe_query(
        """
        select event_type, event_at, user_login, user_name, game_name, prev_game_name,
               viewers_before, viewers_after
        from marts.fct_stream_events
        where event_at >= now() - interval '6 hours'
          and greatest(coalesce(viewers_before, 0), coalesce(viewers_after, 0)) >= 500
        order by event_at desc, greatest(coalesce(viewers_before, 0),
                                         coalesce(viewers_after, 0)) desc
        limit 400
        """
    )
    if events is None or events.empty:
        st.info("No events yet. They appear once a few snapshots have been compared.")
    else:
        shown = events[events.event_type.isin(picked)].head(40)
        rows = "".join(event_row(e) for e in shown.itertuples())
        st.markdown(f'<div class="tp-feed">{rows}</div>', unsafe_allow_html=True)

# --- Raids --------------------------------------------------------------------------


def raid_row(r) -> str:
    def side(url, name, game, extra):
        return (
            f'<div class="side">{twitch_link(login_from_url(url), name)}'
            f'<div class="sub">{html.escape(str(game))} · {extra}</div></div>'
        )

    conf = r.confidence if r.confidence in ("high", "medium", "low") else "low"
    return (
        '<div class="tp-raid">'
        + side(r.source_url, r.source_name, r.source_game,
               f"ended with {short(r.source_viewers)}")
        + '<div class="arrow">➜</div>'
        + side(r.target_url, r.target_name, r.target_game,
               f"{short(r.target_viewers_before)} → {short(r.target_viewers_after)}")
        + f'<div class="meta"><div class="big">+{short(r.viewer_gain)}</div>'
        f'<span class="tp-pill {conf}">{conf}</span>'
        f'<div class="sub" style="color:{MUTED};font-size:.72rem">'
        f'{pd.Timestamp(r.raid_at).strftime("%H:%M")} · {r.match_ratio:.0%} match</div></div>'
        "</div>"
    )


with raids_tab:
    st.markdown(
        "Twitch doesn't publish raids, so these are **inferred**: a stream ends and, in the "
        "same 5 minutes, another channel gains about that many viewers, far more than it "
        "normally moves."
    )
    include_low = st.toggle("Include low-confidence matches (likely coincidences)", value=False)
    raids = safe_query(
        """
        select raid_at, source_name, source_url, source_game, source_language, source_viewers,
               target_name, target_url, target_game, target_language, target_viewers_before,
               target_viewers_after, viewer_gain, target_typical_change, match_ratio,
               signal_to_noise, confidence
        from marts.fct_likely_raids
        where raid_at >= now() - interval '7 days'
        order by raid_at desc
        """
    )
    if raids is not None and not include_low:
        raids = raids[raids.confidence != "low"]

    if raids is None or raids.empty:
        st.info("No likely raids detected yet. They show up as streams end over time.")
    else:
        last_day = raids[raids.raid_at >= pd.Timestamp.now(tz="UTC") - pd.Timedelta(hours=24)]
        biggest = raids.sort_values("viewer_gain", ascending=False).iloc[0]
        most_raided = raids.target_name.value_counts()
        kpis = [
            ("Likely raids", f"{len(last_day):,}", "last 24 hours"),
            ("Viewers moved", short(last_day.viewer_gain.sum()), "last 24 hours"),
            ("Biggest raid", "+" + short(biggest.viewer_gain),
             f"{html.escape(str(biggest.source_name))} ➜ {html.escape(str(biggest.target_name))}"),
            ("Most raided", html.escape(str(most_raided.index[0])),
             f"{most_raided.iloc[0]} raid{'s' if most_raided.iloc[0] != 1 else ''} in 7 days"),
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

        top_flows = raids.sort_values("viewer_gain", ascending=False).head(15)
        sources = list(dict.fromkeys(top_flows.source_name))
        targets = list(dict.fromkeys(top_flows.target_name))
        labels = sources + targets
        fig = go.Figure(
            go.Sankey(
                arrangement="snap",
                node=dict(
                    label=labels,
                    color=[ACCENT] * len(sources) + [SERIES[0]] * len(targets),
                    pad=14, thickness=14, line=dict(width=0),
                    hovertemplate="%{label}<br>%{value:,} viewers<extra></extra>",
                ),
                link=dict(
                    source=[sources.index(s) for s in top_flows.source_name],
                    target=[len(sources) + targets.index(t) for t in top_flows.target_name],
                    value=top_flows.viewer_gain,
                    color="rgba(144,133,233,0.30)",
                    customdata=top_flows.match_ratio,
                    hovertemplate=(
                        "%{source.label} ➜ %{target.label}<br>%{value:,} viewers moved"
                        "<br>%{customdata:.0%} match<extra></extra>"
                    ),
                ),
                textfont=dict(color=INK, size=12),
            )
        )
        section("Who sent viewers to whom", "Biggest raids this week · hover for details")
        style_fig(fig, height=max(320, 34 * len(top_flows)))
        st.plotly_chart(fig, use_container_width=True, config=CHART_CONFIG)

        section("Recent raids", "Click a name to open the channel")
        st.markdown(
            '<div class="tp-feed">' + "".join(raid_row(r) for r in raids.head(25).itertuples())
            + "</div>",
            unsafe_allow_html=True,
        )

        with st.expander("How raid detection works"):
            st.markdown(
                """
1. **Find endings.** A stream with 100+ viewers is missing from the next *two* complete
   snapshots (one missing snapshot could just be a dip below the 25-viewer cutoff).
   Snapshots across a pipeline outage are never compared.
2. **Find candidates.** Every other channel's viewer change over the same 5 minutes.
   A candidate must gain at least 40% of the ending stream's audience and at least
   10% of its own.
3. **Filter out noise.** Big channels swing by thousands on their own. A candidate's gain
   must be at least **3x its typical 5-minute change** over the previous half hour
   (signal-to-noise).
4. **Pick the best match.** Each ending gets its single best target, and each target is
   credited to one source only.
5. **Score confidence.** *High*: 70%+ match, signal-to-noise 5+, same language.
   *Medium*: 55%+ match, signal-to-noise 3+, same language or game.
   Everything else is *low*: with ~5,000 live channels, some channel gains a matching
   number of viewers by pure chance.

Logic lives in `transform/models/marts/fct_likely_raids.sql` and is covered by dbt unit tests.
"""
            )
            st.dataframe(
                raids,
                hide_index=True,
                use_container_width=True,
                column_config={
                    "raid_at": st.column_config.DatetimeColumn("When", format="MMM D, HH:mm"),
                    "source_url": st.column_config.LinkColumn(
                        "From", display_text=r"https://www\.twitch\.tv/(.*)"),
                    "target_url": st.column_config.LinkColumn(
                        "To", display_text=r"https://www\.twitch\.tv/(.*)"),
                    "source_name": None,
                    "target_name": None,
                    "match_ratio": st.column_config.NumberColumn("Match", format="%.2f"),
                    "signal_to_noise": st.column_config.NumberColumn("Signal/noise", format="%.1f"),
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
