{#-
    Turns periodic snapshots into change events (snapshot diffing, the same idea as CDC):

      went_live     a stream appears that started after the previous snapshot
      went_offline  a stream with 100+ viewers is missing from the next TWO snapshots
      game_switch   the same broadcast is in a different category than 5 minutes ago
      viewer_surge  viewers jumped by 300+ and at least 50% since the previous snapshot

    Only complete, back-to-back snapshots are compared (see int_complete_snapshots).
    Requiring two missing snapshots keeps a stream that briefly dipped below the
    25-viewer cutoff from looking like it ended.

    Incremental: each run re-derives the last 90 minutes of events (plus 30 minutes of
    earlier snapshots as context for lag/lead). Offline events can only be confirmed
    10 minutes after the fact, so they land on a later run; delete+insert on event_id
    keeps that idempotent.
-#}
{{
    config(
        materialized='incremental',
        unique_key='event_id',
        incremental_strategy='delete+insert',
        on_schema_change='append_new_columns',
        indexes=[{'columns': ['event_at']}, {'columns': ['event_type', 'event_at']}],
    )
}}

{% set lookback = "interval '90 minutes'" %}
{% set context = "interval '30 minutes'" %}
{% set offline_min_viewers = 100 %}
{% set surge_min_gain = 300 %}

with

{% if is_incremental() %}
watermark as (
    select coalesce(max(event_at), '1970-01-01'::timestamptz) - {{ lookback }} as emit_from
    from {{ this }}
),
{% else %}
watermark as (
    select '1970-01-01'::timestamptz as emit_from
),
{% endif %}

snapshots as (

    select c.*
    from {{ ref('int_complete_snapshots') }} c
    cross join watermark w
    where c.polled_at >= w.emit_from - {{ context }}

),

sightings as (

    select s.*, sn.snapshot_seq, sn.run_id
    from {{ ref('stg_stream_snapshots') }} s
    join snapshots sn on sn.snapshot_id = s.snapshot_id
    -- lets Postgres use the polled_at index instead of scanning all history
    where s.polled_at >= (select min(polled_at) from snapshots)

),

sequenced as (

    select
        *,
        lag(snapshot_seq) over w   as prev_seen_seq,
        lag(run_id) over w         as prev_seen_run_id,
        lag(snapshot_id) over w    as prev_seen_snapshot_id,
        lag(viewer_count) over w   as prev_viewers,
        lag(game_id) over w        as prev_game_id,
        lag(game_name) over w      as prev_game_name,
        lead(snapshot_seq) over w  as next_seen_seq
    from sightings
    window w as (partition by stream_id order by snapshot_seq)

),

-- seen in back-to-back snapshots: safe to compare with 5 minutes ago
consecutive as (

    select *
    from sequenced
    where prev_seen_seq = snapshot_seq - 1
      and prev_seen_run_id = run_id

),

went_live as (

    select
        'went_live'             as event_type,
        s.snapshot_id,
        s.polled_at             as event_at,
        null::uuid              as prev_snapshot_id,
        s.stream_id, s.user_id, s.user_login, s.user_name, s.channel_url, s.language,
        s.game_name,
        null::text              as prev_game_name,
        null::int               as viewers_before,
        s.viewer_count          as viewers_after
    from sequenced s
    join snapshots prev
      on prev.snapshot_seq = s.snapshot_seq - 1
     and prev.run_id = s.run_id
    where s.prev_seen_seq is null
      and s.started_at > prev.polled_at   -- really started, not just crossed the viewer cutoff

),

went_offline as (

    select
        'went_offline'          as event_type,
        next1.snapshot_id,
        next1.polled_at         as event_at,
        s.snapshot_id           as prev_snapshot_id,
        s.stream_id, s.user_id, s.user_login, s.user_name, s.channel_url, s.language,
        s.game_name,
        null::text              as prev_game_name,
        s.viewer_count          as viewers_before,
        null::int               as viewers_after
    from sequenced s
    join snapshots next1
      on next1.snapshot_seq = s.snapshot_seq + 1
     and next1.run_id = s.run_id
    join snapshots next2
      on next2.snapshot_seq = s.snapshot_seq + 2
     and next2.run_id = s.run_id
    where (s.next_seen_seq is null or s.next_seen_seq > s.snapshot_seq + 2)
      and s.viewer_count >= {{ offline_min_viewers }}

),

game_switch as (

    select
        'game_switch'           as event_type,
        snapshot_id,
        polled_at               as event_at,
        prev_seen_snapshot_id   as prev_snapshot_id,
        stream_id, user_id, user_login, user_name, channel_url, language,
        game_name,
        prev_game_name,
        prev_viewers            as viewers_before,
        viewer_count            as viewers_after
    from consecutive
    where game_id is distinct from prev_game_id

),

viewer_surge as (

    select
        'viewer_surge'          as event_type,
        snapshot_id,
        polled_at               as event_at,
        prev_seen_snapshot_id   as prev_snapshot_id,
        stream_id, user_id, user_login, user_name, channel_url, language,
        game_name,
        null::text              as prev_game_name,
        prev_viewers            as viewers_before,
        viewer_count            as viewers_after
    from consecutive
    where viewer_count - prev_viewers >= {{ surge_min_gain }}
      and viewer_count >= prev_viewers * 1.5

),

all_events as (

    select * from went_live
    union all select * from went_offline
    union all select * from game_switch
    union all select * from viewer_surge

)

select
    md5(event_type || '|' || stream_id || '|' || snapshot_id::text) as event_id,
    e.*
from all_events e
cross join watermark w
where e.event_at >= w.emit_from
