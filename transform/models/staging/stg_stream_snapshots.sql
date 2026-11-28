select
    snapshot_id,
    polled_at,
    date_trunc('hour', polled_at)                         as polled_hour,
    stream_id,
    user_id,
    lower(user_login)                                     as user_login,
    coalesce(user_name, user_login)                       as user_name,
    'https://www.twitch.tv/' || lower(user_login)         as channel_url,
    -- Twitch gives a template like ...-{width}x{height}.jpg; fill in a 16:9 card size
    replace(replace(payload ->> 'thumbnail_url', '{width}', '440'), '{height}', '248')
                                                          as thumbnail_url,
    coalesce(game_id, 'unknown')                          as game_id,
    -- the Helix API returns some category names HTML-encoded ("Stack &amp; Sus")
    coalesce(replace(game_name, '&amp;', '&'), 'Unknown') as game_name,
    title,
    viewer_count,
    started_at,
    round(extract(epoch from (polled_at - started_at)) / 60.0)::int as minutes_live,
    language,
    -- comma-separated text rather than text[]: simpler downstream, and dbt unit-test
    -- fixtures can't cast Postgres array columns
    array_to_string(tags, ', ')                           as tags,
    is_mature
from {{ source('raw', 'stream_snapshots') }}
