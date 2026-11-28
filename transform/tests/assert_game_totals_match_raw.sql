-- Reconciliation: total viewers per snapshot in the fact table must equal the raw data.
-- Catches bugs in the aggregation or the incremental logic.
with raw_totals as (
    select snapshot_id, sum(viewer_count) as viewers
    from {{ ref('stg_stream_snapshots') }}
    group by snapshot_id
),

fact_totals as (
    select snapshot_id, sum(total_viewers) as viewers
    from {{ ref('fct_game_snapshots') }}
    group by snapshot_id
)

select r.snapshot_id, r.viewers as raw_viewers, f.viewers as fact_viewers
from raw_totals r
left join fact_totals f on f.snapshot_id = r.snapshot_id
where f.viewers is distinct from r.viewers
