{{ config(severity='warn') }}

-- Warn if a completed poll (older than 10 minutes, so not still in flight) has fewer rows
-- in the warehouse than the producer said it published.
select *
from {{ ref('mart_pipeline_health') }}
where missing_rows > 0
  and polled_at < now() - interval '10 minutes'
