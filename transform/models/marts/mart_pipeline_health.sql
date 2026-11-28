{{ config(materialized='view') }}

-- Did every stream the producer published make it into the warehouse?
-- missing_rows > 0 means messages were lost or are still in flight.

with loaded as (

    select snapshot_id, count(*) as rows_loaded
    from {{ source('raw', 'stream_snapshots') }}
    group by snapshot_id

)

select
    r.snapshot_id,
    r.polled_at,
    r.status,
    r.poll_seconds,
    r.pages_fetched,
    r.duplicates_dropped,
    r.streams_published,
    coalesce(l.rows_loaded, 0)                          as rows_loaded,
    r.streams_published - coalesce(l.rows_loaded, 0)    as missing_rows,
    r.error
from {{ ref('stg_poll_runs') }} r
left join loaded l on l.snapshot_id = r.snapshot_id
