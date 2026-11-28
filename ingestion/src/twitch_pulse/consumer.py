"""Load messages from Kafka into the raw.* tables in Postgres.

Delivery guarantee: at-least-once from Kafka, made effectively exactly-once by the
warehouse. Offsets are committed only after the database transaction commits, so a
crash replays the last batch; the primary keys on the raw tables turn those replays
into no-ops (ON CONFLICT DO NOTHING).

Messages that fail validation go to the dead-letter topic with the error attached,
so one bad record can't block the pipeline.

Run with:  python -m twitch_pulse.consumer
"""

from __future__ import annotations

import logging
import signal
import sys
import threading
import time

import psycopg
from confluent_kafka import Consumer, Producer
from psycopg.types.json import Jsonb

from .config import Settings
from .kafka_admin import ensure_topics
from .messages import InvalidMessage, parse_poll_run, parse_snapshot

log = logging.getLogger("twitch_pulse.consumer")

INSERT_SNAPSHOT = """
insert into raw.stream_snapshots (
    snapshot_id, polled_at, stream_id, user_id, user_login, user_name, game_id, game_name,
    title, viewer_count, started_at, language, tags, is_mature, payload,
    kafka_partition, kafka_offset
) values (
    %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
)
on conflict (snapshot_id, stream_id) do nothing
"""

INSERT_POLL_RUN = """
insert into raw.poll_runs (
    snapshot_id, polled_at, finished_at, status, streams_published, pages_fetched,
    duplicates_dropped, error
) values (%s, %s, %s, %s, %s, %s, %s, %s)
on conflict (snapshot_id) do nothing
"""


class Loader:
    def __init__(self, conn, dlq_producer, settings: Settings) -> None:
        self.conn = conn
        self.dlq = dlq_producer
        self.settings = settings

    def _dead_letter(self, msg, reason: str) -> None:
        log.warning(
            "dead-lettering %s[%d]@%d: %s", msg.topic(), msg.partition(), msg.offset(), reason
        )
        self.dlq.produce(
            self.settings.dlq_topic,
            key=msg.key(),
            value=msg.value(),
            headers=[
                ("error", reason.encode()),
                ("source_topic", msg.topic().encode()),
                ("source_partition", str(msg.partition()).encode()),
                ("source_offset", str(msg.offset()).encode()),
            ],
        )

    def load(self, messages) -> tuple[int, int, int]:
        """Validate and load a batch. Returns (snapshot rows, poll-run rows, dead-lettered)."""
        snapshots, runs, dead = [], [], 0

        for msg in messages:
            if msg.error():
                log.warning("kafka error: %s", msg.error())
                continue
            try:
                if msg.topic() == self.settings.snapshots_topic:
                    r = parse_snapshot(msg.value())
                    snapshots.append((
                        r.snapshot_id, r.polled_at, r.stream_id, r.user_id, r.user_login,
                        r.user_name, r.game_id, r.game_name, r.title, r.viewer_count,
                        r.started_at, r.language, r.tags, r.is_mature, Jsonb(r.payload),
                        msg.partition(), msg.offset(),
                    ))
                elif msg.topic() == self.settings.poll_runs_topic:
                    p = parse_poll_run(msg.value())
                    runs.append((
                        p.snapshot_id, p.polled_at, p.finished_at, p.status,
                        p.streams_published, p.pages_fetched, p.duplicates_dropped, p.error,
                    ))
            except InvalidMessage as exc:
                self._dead_letter(msg, str(exc))
                dead += 1

        if dead and self.dlq.flush(10):
            # Don't commit offsets for messages we failed to park somewhere.
            raise RuntimeError("could not write to the dead-letter topic")

        with self.conn.transaction():
            with self.conn.cursor() as cur:
                if snapshots:
                    cur.executemany(INSERT_SNAPSHOT, snapshots)
                if runs:
                    cur.executemany(INSERT_POLL_RUN, runs)

        return len(snapshots), len(runs), dead


def connect(url: str, attempts: int = 20, delay: float = 3.0) -> psycopg.Connection:
    for attempt in range(1, attempts + 1):
        try:
            return psycopg.connect(url, autocommit=True)
        except psycopg.OperationalError as exc:
            log.warning("database not ready (%d/%d): %s", attempt, attempts, exc)
            time.sleep(delay)
    raise RuntimeError("could not connect to the database")


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    settings = Settings.from_env()
    ensure_topics(settings)

    conn = connect(settings.database_url)
    consumer = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": settings.consumer_group,
            "client.id": "warehouse-loader",
            "enable.auto.commit": False,  # we commit after the DB transaction
            "auto.offset.reset": "earliest",
        }
    )
    dlq = Producer({"bootstrap.servers": settings.kafka_bootstrap_servers, "acks": "all"})
    loader = Loader(conn, dlq, settings)

    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())

    consumer.subscribe([settings.snapshots_topic, settings.poll_runs_topic])
    log.info("consuming %s, %s", settings.snapshots_topic, settings.poll_runs_topic)
    try:
        while not stop.is_set():
            batch = consumer.consume(num_messages=settings.batch_size, timeout=1.0)
            if not batch:
                continue
            loaded, runs, dead = loader.load(batch)
            consumer.commit(asynchronous=False)
            log.info("loaded %d snapshot rows, %d poll runs, %d dead-lettered", loaded, runs, dead)
    finally:
        # Offsets for an unfinished batch are never committed, so a restart replays it.
        consumer.close()
        conn.close()
    log.info("consumer stopped")
    return 0


if __name__ == "__main__":
    sys.exit(main())
