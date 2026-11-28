"""Settings loaded from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass


def _env(name: str, default: str) -> str:
    value = os.environ.get(name, "").strip()
    return value or default


@dataclass(frozen=True)
class Settings:
    kafka_bootstrap_servers: str = "localhost:19092"
    snapshots_topic: str = "twitch.stream_snapshots"
    poll_runs_topic: str = "twitch.poll_runs"
    dlq_topic: str = "twitch.dead_letter"
    commands_topic: str = "twitch.commands"

    twitch_client_id: str = ""
    twitch_client_secret: str = ""
    poll_interval_seconds: int = 180
    # On-demand refreshes are ignored if the last poll started less than this long ago,
    # so a button can't hammer the Twitch API.
    min_refresh_gap_seconds: int = 60
    min_viewers: int = 25
    max_pages: int = 100

    database_url: str = "postgresql://twitch:twitch@localhost:5432/twitch"
    consumer_group: str = "warehouse-loader"
    batch_size: int = 500

    @classmethod
    def from_env(cls) -> Settings:
        d = cls()
        return cls(
            kafka_bootstrap_servers=_env("KAFKA_BOOTSTRAP_SERVERS", d.kafka_bootstrap_servers),
            snapshots_topic=_env("SNAPSHOTS_TOPIC", d.snapshots_topic),
            poll_runs_topic=_env("POLL_RUNS_TOPIC", d.poll_runs_topic),
            dlq_topic=_env("DLQ_TOPIC", d.dlq_topic),
            commands_topic=_env("COMMANDS_TOPIC", d.commands_topic),
            min_refresh_gap_seconds=int(
                _env("MIN_REFRESH_GAP_SECONDS", str(d.min_refresh_gap_seconds))
            ),
            twitch_client_id=_env("TWITCH_CLIENT_ID", ""),
            twitch_client_secret=_env("TWITCH_CLIENT_SECRET", ""),
            poll_interval_seconds=int(_env("POLL_INTERVAL_SECONDS", str(d.poll_interval_seconds))),
            min_viewers=int(_env("MIN_VIEWERS", str(d.min_viewers))),
            max_pages=int(_env("MAX_PAGES", str(d.max_pages))),
            database_url=_env("DATABASE_URL", d.database_url),
            consumer_group=_env("CONSUMER_GROUP", d.consumer_group),
            batch_size=int(_env("BATCH_SIZE", str(d.batch_size))),
        )
