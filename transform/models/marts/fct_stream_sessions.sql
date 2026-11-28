-- One row per broadcast (Twitch keeps the same stream id when a streamer switches games).

with snapshots as (

    select * from {{ ref('stg_stream_snapshots') }}

),

game_time as (

    -- Rank the games played during each stream by how many snapshots they appeared in.
    select
        stream_id,
        game_name,
        row_number() over (
            partition by stream_id
            order by count(*) desc, game_name
        ) as game_rank
    from snapshots
    group by stream_id, game_name

),

main_game as (

    select stream_id, game_name as main_game
    from game_time
    where game_rank = 1

)

select
    s.stream_id,
    max(s.user_id)                          as user_id,
    max(s.user_login)                       as user_login,
    max(s.user_name)                        as user_name,
    max(s.channel_url)                      as channel_url,
    m.main_game,
    count(distinct s.game_id)               as games_played,
    min(s.started_at)                       as started_at,
    min(s.polled_at)                        as first_seen_at,
    max(s.polled_at)                        as last_seen_at,
    count(*)                                as snapshots_seen,
    max(s.viewer_count)                     as peak_viewers,
    round(avg(s.viewer_count))::int         as avg_viewers,
    max(s.language)                         as language
from snapshots s
join main_game m on m.stream_id = s.stream_id
group by s.stream_id, m.main_game
