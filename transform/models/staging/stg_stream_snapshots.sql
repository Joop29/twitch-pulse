select
    snapshot_id,
    polled_at,
    date_trunc('hour', polled_at)                         as polled_hour,
    stream_id,
    user_id,
    lower(user_login)                                     as user_login,
    coalesce(user_name, user_login)                       as user_name,
    coalesce(game_id, 'unknown')                          as game_id,
    coalesce(game_name, 'Unknown')                        as game_name,
    title,
    viewer_count,
    started_at,
    round(extract(epoch from (polled_at - started_at)) / 60.0)::int as minutes_live,
    language,
    tags,
    is_mature
from {{ source('raw', 'stream_snapshots') }}
