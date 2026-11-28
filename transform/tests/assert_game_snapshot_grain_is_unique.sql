-- fct_game_snapshots must have exactly one row per (snapshot_id, game_id).
select snapshot_id, game_id, count(*) as n
from {{ ref('fct_game_snapshots') }}
group by snapshot_id, game_id
having count(*) > 1
