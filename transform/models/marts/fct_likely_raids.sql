{#-
    Infers raids (a streamer ending their broadcast and sending their viewers to another
    channel). The Twitch API doesn't publish raids, so we look for the fingerprint:

      stream A ends between two snapshots, and in that same 5-minute window stream B
      gains roughly as many viewers as A had, far more than B normally moves.

    Two scores decide it:

      match_ratio      smaller of (B's gain, A's audience) / larger of the two.
                       1.0 = B gained exactly A's audience.
      signal_to_noise  B's gain / B's typical 5-minute change over the previous half
                       hour. Big channels swing by thousands on their own; without this
                       they would "match" almost every stream that ends.

    A candidate must pass both floors and be at least 10% of B's audience. Each ending
    is matched to its best target, and each target to its best source, so one jump is
    never credited to two raiders.

    confidence:
      high    match >= 0.7, signal/noise >= 5, same language
      medium  match >= 0.55, signal/noise >= 3, same language or same game
      low     everything else that passed the floors (likely coincidences)
-#}
{{
    config(
        materialized='incremental',
        unique_key='raid_id',
        incremental_strategy='delete+insert',
        on_schema_change='append_new_columns',
        indexes=[{'columns': ['raid_at']}],
    )
}}

{% set min_gain = 50 %}
{% set min_ratio = 0.4 %}
{% set min_share_of_target = 0.10 %}
{% set min_signal_to_noise = 3 %}
{% set history_snapshots = 6 %}

with endings as (

    select e.*, c.snapshot_seq as last_seen_seq
    from {{ ref('fct_stream_events') }} e
    join {{ ref('int_complete_snapshots') }} c on c.snapshot_id = e.prev_snapshot_id
    where e.event_type = 'went_offline'
    {% if is_incremental() %}
      and e.event_at >= (
          select coalesce(max(raid_at), '1970-01-01'::timestamptz) - interval '90 minutes'
          from {{ this }}
      )
    {% endif %}

),

-- every stream's viewers in the snapshot before and the snapshot after each ending
before_end as (

    select snapshot_id, stream_id, viewer_count
    from {{ ref('stg_stream_snapshots') }}
    where snapshot_id in (select prev_snapshot_id from endings)

),

after_end as (

    select snapshot_id, stream_id, user_id, user_name, channel_url, game_name, language,
           viewer_count
    from {{ ref('stg_stream_snapshots') }}
    where snapshot_id in (select snapshot_id from endings)

),

candidates as (

    select
        e.event_id,
        e.last_seen_seq,
        e.event_at                           as raid_at,
        e.stream_id                          as source_stream_id,
        e.user_id                            as source_user_id,
        e.user_name                          as source_name,
        e.channel_url                        as source_url,
        e.game_name                          as source_game,
        e.language                           as source_language,
        e.viewers_before                     as source_viewers,
        a.stream_id                          as target_stream_id,
        a.user_id                            as target_user_id,
        a.user_name                          as target_name,
        a.channel_url                        as target_url,
        a.game_name                          as target_game,
        a.language                           as target_language,
        b.viewer_count                       as target_viewers_before,
        a.viewer_count                       as target_viewers_after,
        a.viewer_count - b.viewer_count      as viewer_gain
    from endings e
    join after_end a
      on a.snapshot_id = e.snapshot_id
    join before_end b
      on b.snapshot_id = e.prev_snapshot_id
     and b.stream_id = a.stream_id
    where a.user_id <> e.user_id
      and a.viewer_count - b.viewer_count >= {{ min_gain }}
      and a.viewer_count - b.viewer_count >= {{ min_ratio }} * e.viewers_before
      and a.viewer_count - b.viewer_count >= {{ min_share_of_target }} * b.viewer_count

),

-- each candidate target's viewer counts over the half hour before the ending
history_snapshots as (

    select c.snapshot_id, c.snapshot_seq
    from {{ ref('int_complete_snapshots') }} c
    where c.snapshot_seq between (select min(last_seen_seq) from endings) - {{ history_snapshots }}
                             and (select max(last_seen_seq) from endings)

),

target_history as (

    select
        cand.event_id,
        cand.target_stream_id,
        h.snapshot_seq,
        s.viewer_count - lag(s.viewer_count) over (
            partition by cand.event_id, cand.target_stream_id order by h.snapshot_seq
        ) as change
    from candidates cand
    join history_snapshots h
      on h.snapshot_seq between cand.last_seen_seq - {{ history_snapshots }} and cand.last_seen_seq
    join {{ ref('stg_stream_snapshots') }} s
      on s.snapshot_id = h.snapshot_id
     and s.stream_id = cand.target_stream_id

),

target_noise as (

    select
        event_id,
        target_stream_id,
        avg(abs(change))  as typical_change,
        count(change)     as changes_observed
    from target_history
    group by event_id, target_stream_id

),

scored as (

    select
        c.*,
        least(c.viewer_gain, c.source_viewers)::numeric
            / greatest(c.viewer_gain, c.source_viewers)          as match_ratio,
        c.viewer_gain / greatest(n.typical_change, 1)            as signal_to_noise,
        round(n.typical_change)                                  as target_typical_change
    from candidates c
    join target_noise n
      on n.event_id = c.event_id
     and n.target_stream_id = c.target_stream_id
    where n.changes_observed >= 2   -- can't judge "unusual" without some history
      and c.viewer_gain >= {{ min_signal_to_noise }} * greatest(n.typical_change, 1)

),

best_target_per_source as (

    select *,
        row_number() over (
            partition by event_id
            order by match_ratio desc, signal_to_noise desc, target_stream_id
        ) as source_rank
    from scored

),

best_source_per_target as (

    select *,
        row_number() over (
            partition by target_stream_id, raid_at
            order by match_ratio desc, source_viewers desc, source_stream_id
        ) as target_rank
    from best_target_per_source
    where source_rank = 1

)

select
    md5(event_id)                                    as raid_id,
    raid_at,
    source_stream_id, source_user_id, source_name, source_url, source_game,
    source_language, source_viewers,
    target_stream_id, target_user_id, target_name, target_url, target_game,
    target_language, target_viewers_before, target_viewers_after, viewer_gain,
    target_typical_change,
    round(match_ratio, 2)                            as match_ratio,
    round(signal_to_noise, 1)                        as signal_to_noise,
    source_game = target_game                        as same_game,
    case
        when match_ratio >= 0.7 and signal_to_noise >= 5
             and source_language = target_language then 'high'
        -- with ~5,000 live channels, SOME channel gains a matching number by chance;
        -- a shared language or game is what makes a match more than a coincidence
        when match_ratio >= 0.55 and signal_to_noise >= 3
             and (source_language = target_language or source_game = target_game) then 'medium'
        else 'low'
    end                                              as confidence
from best_source_per_target
where target_rank = 1
  and match_ratio >= {{ min_ratio }}
