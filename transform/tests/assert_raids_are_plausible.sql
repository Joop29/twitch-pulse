-- Every inferred raid must go to a different channel, have a real viewer gain, and a
-- match ratio inside the range the model allows.
select *
from {{ ref('fct_likely_raids') }}
where source_user_id = target_user_id
   or viewer_gain <= 0
   or match_ratio < 0.4
   or match_ratio > 1
