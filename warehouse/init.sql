-- Raw landing tables. The consumer writes here; dbt reads from here.
-- Primary keys make the load idempotent: replaying Kafka messages can't create duplicates.

create schema if not exists raw;

create table if not exists raw.stream_snapshots (
    snapshot_id      uuid        not null,
    polled_at        timestamptz not null,
    stream_id        text        not null,
    user_id          text        not null,
    user_login       text        not null,
    user_name        text,
    game_id          text,
    game_name        text,
    title            text,
    viewer_count     integer     not null check (viewer_count >= 0),
    started_at       timestamptz not null,
    language         text,
    tags             text[]      not null default '{}',
    is_mature        boolean     not null default false,
    payload          jsonb       not null,          -- original API record, for replay / schema drift
    kafka_partition  integer     not null,
    kafka_offset     bigint      not null,
    ingested_at      timestamptz not null default now(),
    primary key (snapshot_id, stream_id)
);

create index if not exists stream_snapshots_polled_at_idx on raw.stream_snapshots (polled_at);
create index if not exists stream_snapshots_game_idx on raw.stream_snapshots (game_id, polled_at);

-- One row per poll, written by the producer after each snapshot.
-- Lets us check that every stream we published actually landed.
create table if not exists raw.poll_runs (
    snapshot_id         uuid        primary key,
    polled_at           timestamptz not null,
    finished_at         timestamptz not null,
    status              text        not null,
    streams_published   integer     not null,
    pages_fetched       integer     not null,
    duplicates_dropped  integer     not null,
    error               text,
    ingested_at         timestamptz not null default now()
);
