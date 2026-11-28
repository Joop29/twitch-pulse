select
    snapshot_id,
    polled_at,
    finished_at,
    extract(epoch from (finished_at - polled_at))::numeric(10, 1) as poll_seconds,
    status,
    streams_published,
    pages_fetched,
    duplicates_dropped,
    error
from {{ source('raw', 'poll_runs') }}
