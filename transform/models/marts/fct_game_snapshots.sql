{#-
    One row per game per snapshot: how many people were watching it at that moment.

    Incremental: each run only recomputes the last hour of snapshots, so the cost stays
    flat as history grows. The one-hour lookback picks up rows that arrived late (e.g.
    the consumer was restarted mid-snapshot); delete+insert replaces those snapshots.
-#}
{{
    config(
        materialized='incremental',
        unique_key=['snapshot_id', 'game_id'],
        incremental_strategy='delete+insert',
        on_schema_change='append_new_columns',
        indexes=[{'columns': ['polled_at']}, {'columns': ['game_id', 'polled_at']}],
    )
}}

with snapshots as (

    select *
    from {{ ref('stg_stream_snapshots') }}
    {% if is_incremental() %}
    where polled_at >= (
        select coalesce(max(polled_at), '1970-01-01'::timestamptz) - interval '1 hour'
        from {{ this }}
    )
    {% endif %}

),

ranked as (

    select
        *,
        row_number() over (
            partition by snapshot_id, game_id
            order by viewer_count desc, stream_id
        ) as channel_rank
    from snapshots

)

select
    snapshot_id,
    polled_at,
    polled_hour,
    game_id,
    max(game_name)                                                  as game_name,
    sum(viewer_count)                                               as total_viewers,
    count(*)                                                        as live_channels,
    round(sum(viewer_count)::numeric / count(*), 1)                 as viewers_per_channel,
    max(case when channel_rank = 1 then user_name end)              as top_channel,
    max(case when channel_rank = 1 then channel_url end)            as top_channel_url,
    max(case when channel_rank = 1 then viewer_count end)           as top_channel_viewers,
    -- Share of the game's audience held by its biggest channel (1.0 = one streamer owns it)
    round(
        max(case when channel_rank = 1 then viewer_count end)::numeric
        / nullif(sum(viewer_count), 0), 3
    )                                                               as top_channel_share
from ranked
group by snapshot_id, polled_at, polled_hour, game_id
