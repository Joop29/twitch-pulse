{#-
    Momentum for every channel in the latest complete snapshot:

      gain_30m   viewers now vs the snapshot closest to 30 minutes ago
      vs_usual   viewers now vs the channel's own average over previous broadcasts in
                 the last 7 days (its "usual" audience), so a small streamer tripling
                 their audience stands out even if a big one has more viewers.
-#}

with latest as (

    select snapshot_id, polled_at
    from {{ ref('int_complete_snapshots') }}
    order by polled_at desc
    limit 1

),

thirty_min_ago as (

    select c.snapshot_id, c.polled_at
    from {{ ref('int_complete_snapshots') }} c
    cross join latest l
    where c.polled_at between l.polled_at - interval '40 minutes'
                          and l.polled_at - interval '20 minutes'
    order by abs(extract(epoch from (c.polled_at - (l.polled_at - interval '30 minutes'))))
    limit 1

),

now_rows as (

    select s.*
    from {{ ref('stg_stream_snapshots') }} s
    join latest l on l.snapshot_id = s.snapshot_id

),

then_rows as (

    select s.stream_id, s.viewer_count
    from {{ ref('stg_stream_snapshots') }} s
    join thirty_min_ago t on t.snapshot_id = s.snapshot_id

),

usual as (

    -- previous broadcasts only: the current one would inflate its own baseline
    select
        user_id,
        count(*)                        as previous_broadcasts,
        round(avg(avg_viewers))::int    as usual_viewers
    from {{ ref('fct_stream_sessions') }}
    where last_seen_at >= now() - interval '7 days'
      and stream_id not in (select stream_id from now_rows)
    group by user_id

)

select
    n.stream_id,
    n.user_id,
    n.user_login,
    n.user_name,
    n.channel_url,
    n.thumbnail_url,
    n.is_mature,
    n.game_name,
    n.title,
    n.language,
    n.minutes_live,
    n.viewer_count                                                      as viewers_now,
    t.viewer_count                                                      as viewers_30m_ago,
    n.viewer_count - t.viewer_count                                     as gain_30m,
    round(100.0 * (n.viewer_count - t.viewer_count) / nullif(t.viewer_count, 0), 1)
                                                                        as gain_30m_pct,
    u.usual_viewers,
    u.previous_broadcasts,
    round(n.viewer_count::numeric / nullif(u.usual_viewers, 0), 2)      as vs_usual,
    l.polled_at                                                         as as_of
from now_rows n
cross join latest l
left join then_rows t on t.stream_id = n.stream_id
left join usual u on u.user_id = n.user_id
