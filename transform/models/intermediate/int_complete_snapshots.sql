{#-
    The snapshots we trust for "what changed between snapshots" logic.

    A snapshot counts only if its poll finished successfully (the producer's poll-run
    record has arrived and says "success"). Snapshots are numbered in order, and split
    into runs wherever the pipeline was down for more than 12 minutes, so events are
    never inferred across an outage: a stream "disappearing" during downtime means
    nothing.
-#}

with good_polls as (

    select snapshot_id, polled_at
    from {{ ref('stg_poll_runs') }}
    where status = 'success'

),

ordered as (

    select
        snapshot_id,
        polled_at,
        lag(polled_at) over (order by polled_at) as prev_polled_at
    from good_polls

)

select
    snapshot_id,
    polled_at,
    prev_polled_at,
    row_number() over (order by polled_at)                       as snapshot_seq,
    sum(
        case
            when prev_polled_at is null
              or polled_at - prev_polled_at > interval '12 minutes' then 1
            else 0
        end
    ) over (order by polled_at rows between unbounded preceding and current row) as run_id
from ordered
