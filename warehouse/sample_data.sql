-- Synthetic sample data: 24 hours of snapshots every 5 minutes for 10 made-up channels.
-- Used by CI to test the dbt models, and handy for trying the dashboard without Twitch
-- credentials. All snapshot ids are derived from md5('sample-snapshot-N'), so loading
-- this twice changes nothing.
--
-- Remove it later with:  delete from raw.stream_snapshots where kafka_partition = -1;
--                        delete from raw.poll_runs where error = 'sample data';

with snaps as (
    select
        n,
        md5('sample-snapshot-' || n)::uuid                     as snapshot_id,
        date_trunc('minute', now()) - n * interval '5 minutes' as polled_at
    from generate_series(0, 287) as n
),

channels (stream_id, user_id, user_login, user_name, game_id, game_name,
          base_viewers, phase_hours, language) as (
    values
        ('1001', 'u1001', 'tftqueen',       'TFTQueen',       '513143', 'Teamfight Tactics',  6000, 0, 'en'),
        ('1002', 'u1002', 'rerollking',     'RerollKing',     '513143', 'Teamfight Tactics',  1500, 3, 'en'),
        ('1003', 'u1003', 'augmentenjoyer', 'AugmentEnjoyer', '513143', 'Teamfight Tactics',   400, 9, 'ko'),
        ('2001', 'u2001', 'midlaner',       'Midlaner',       '21779',  'League of Legends', 30000, 9, 'ko'),
        ('2002', 'u2002', 'junglegap',      'JungleGap',      '21779',  'League of Legends',  9000, 0, 'en'),
        ('2003', 'u2003', 'supportmain',    'SupportMain',    '21779',  'League of Legends',   700, 2, 'es'),
        ('3001', 'u3001', 'bigchatter',     'BigChatter',     '509658', 'Just Chatting',     45000, 0, 'en'),
        ('3002', 'u3002', 'cozychats',      'CozyChats',      '509658', 'Just Chatting',      2000, 1, 'en'),
        ('4001', 'u4001', 'clutchgod',      'ClutchGod',      '516575', 'VALORANT',          15000, 0, 'en'),
        ('5001', 'u5001', 'mystery',        'Mystery',        null,     null,                   90, 5, 'en')
)

insert into raw.stream_snapshots (
    snapshot_id, polled_at, stream_id, user_id, user_login, user_name, game_id, game_name,
    title, viewer_count, started_at, language, tags, is_mature, payload,
    kafka_partition, kafka_offset
)
select
    s.snapshot_id,
    s.polled_at,
    c.stream_id,
    c.user_id,
    c.user_login,
    c.user_name,
    c.game_id,
    c.game_name,
    'sample stream',
    -- daily viewing cycle: +/- 35% around the base, peaking at a different hour per channel
    greatest(0, round(c.base_viewers * (1 + 0.35 * sin(
        (extract(epoch from s.polled_at) / 3600.0 + c.phase_hours) * 2 * pi() / 24
    ))))::int,
    date_trunc('minute', now()) - interval '24 hours 10 minutes',
    c.language,
    array['Sample'],
    false,
    jsonb_build_object('id', c.stream_id, 'user_login', c.user_login, 'sample', true),
    -1,        -- partition -1 marks sample rows
    s.n
from snaps s
cross join channels c
on conflict (snapshot_id, stream_id) do nothing;

insert into raw.poll_runs (
    snapshot_id, polled_at, finished_at, status, streams_published, pages_fetched,
    duplicates_dropped, error
)
select
    md5('sample-snapshot-' || n)::uuid,
    date_trunc('minute', now()) - n * interval '5 minutes',
    date_trunc('minute', now()) - n * interval '5 minutes' + interval '4 seconds',
    'success',
    10,
    1,
    case when n % 50 = 0 then 1 else 0 end,
    'sample data'
from generate_series(0, 287) as n
on conflict (snapshot_id) do nothing;
