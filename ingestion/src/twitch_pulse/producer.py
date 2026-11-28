"""Poll Twitch on a fixed interval and publish each live stream to Kafka.

Each poll is a "snapshot": every stream in it shares one snapshot_id and polled_at.
After the snapshot, a summary message goes to the poll-runs topic so the warehouse
can check that everything published actually arrived.

Run with:  python -m twitch_pulse.producer
"""

from __future__ import annotations

import logging
import signal
import sys
import threading
import time
import uuid
from collections.abc import Callable
from datetime import UTC, datetime

from confluent_kafka import Producer

from .config import Settings
from .kafka_admin import ensure_topics
from .messages import encode, poll_run_message, snapshot_message
from .twitch_client import FetchStats, TwitchAPIError, TwitchClient

log = logging.getLogger("twitch_pulse.producer")


def _utcnow() -> datetime:
    return datetime.now(UTC)


def _produce(producer, topic: str, key: bytes, value: bytes, on_delivery=None) -> None:
    # produce() raises BufferError when the local queue is full; poll() drains it.
    while True:
        try:
            producer.produce(topic, key=key, value=value, on_delivery=on_delivery)
            break
        except BufferError:
            producer.poll(0.5)
    producer.poll(0)


def run_once(
    client: TwitchClient,
    producer,
    settings: Settings,
    now: Callable[[], datetime] = _utcnow,
) -> dict:
    snapshot_id = str(uuid.uuid4())
    polled_at = now()
    stats = FetchStats()
    delivery_errors: list = []

    def on_delivery(err, _msg) -> None:
        if err is not None:
            delivery_errors.append(err)

    sent = 0
    status = "success"
    error: str | None = None
    try:
        for stream in client.iter_live_streams(settings.min_viewers, settings.max_pages, stats):
            message = snapshot_message(stream, snapshot_id, polled_at)
            _produce(
                producer,
                settings.snapshots_topic,
                key=str(stream["id"]).encode(),
                value=encode(message),
                on_delivery=on_delivery,
            )
            sent += 1
    except TwitchAPIError as exc:
        log.error("snapshot %s stopped early: %s", snapshot_id, exc)
        status = "partial" if sent else "failed"
        error = str(exc)

    unflushed = producer.flush(30)
    if delivery_errors or unflushed:
        if status == "success":
            status = "partial"
        error = error or f"{len(delivery_errors)} delivery errors, {unflushed} unflushed"

    run = poll_run_message(
        snapshot_id=snapshot_id,
        polled_at=polled_at,
        finished_at=now(),
        status=status,
        streams_published=max(sent - len(delivery_errors) - unflushed, 0),
        pages_fetched=stats.pages,
        duplicates_dropped=stats.duplicates_dropped,
        error=error,
    )
    _produce(producer, settings.poll_runs_topic, key=snapshot_id.encode(), value=encode(run))
    producer.flush(10)
    return run


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    settings = Settings.from_env()
    if not settings.twitch_client_id or not settings.twitch_client_secret:
        log.error("TWITCH_CLIENT_ID and TWITCH_CLIENT_SECRET must be set (see .env.example)")
        return 2

    ensure_topics(settings)
    producer = Producer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "client.id": "twitch-poller",
            "enable.idempotence": True,  # no duplicates from producer retries
            "acks": "all",
            "compression.type": "zstd",
            "linger.ms": 50,
        }
    )
    client = TwitchClient(settings.twitch_client_id, settings.twitch_client_secret)

    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())

    log.info(
        "polling every %ds (min_viewers=%d, max_pages=%d)",
        settings.poll_interval_seconds,
        settings.min_viewers,
        settings.max_pages,
    )
    next_run = time.monotonic()
    while not stop.is_set():
        run = run_once(client, producer, settings)
        log.info(
            "snapshot %s: status=%s streams=%d pages=%d duplicates_dropped=%d",
            run["snapshot_id"],
            run["status"],
            run["streams_published"],
            run["pages_fetched"],
            run["duplicates_dropped"],
        )
        # Keep a steady cadence; if a poll overran, start the next one right away.
        next_run = max(next_run + settings.poll_interval_seconds, time.monotonic())
        stop.wait(max(0.0, next_run - time.monotonic()))

    producer.flush(10)
    log.info("producer stopped")
    return 0


if __name__ == "__main__":
    sys.exit(main())
