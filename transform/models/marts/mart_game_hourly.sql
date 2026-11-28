-- Hourly viewership per game: the main table behind the trend charts.

select
    polled_hour,
    game_id,
    max(game_name)                                                  as game_name,
    round(avg(total_viewers))::int                                  as avg_viewers,
    max(total_viewers)                                              as peak_viewers,
    round(avg(live_channels))::int                                  as avg_channels,
    round(avg(total_viewers) / nullif(avg(live_channels), 0), 1)    as viewers_per_channel,
    count(*)                                                        as snapshots
from {{ ref('fct_game_snapshots') }}
group by polled_hour, game_id
