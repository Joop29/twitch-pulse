"""Poll Twitch on a fixed interval (or on request) and publish each live stream to Kafka.

On-demand refreshes arrive as messages on the commands topic (the dashboard's
"Update now" button sends them).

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

from confluent_kafka import Consumer, Producer

from .config import Settings
from .kafka_admin import ensure_topics
from .messages import (
    InvalidMessage,
    encode,
    parse_command,
    poll_run_message,
    snapshot_message,
)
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


def wait_for_next_poll(
    commands,
    stop: threading.Event,
    next_run: float,
    last_poll_started: float,
    min_gap_seconds: float,
    clock: Callable[[], float] = time.monotonic,
) -> str:
    """Block until the next scheduled poll, an accepted refresh request, or shutdown.

    Returns "schedule", "refresh" or "stop". Refresh requests arriving within
    min_gap_seconds of the last poll are dropped: the data is already that fresh, and
    it keeps a button from hammering the Twitch API.
    """
    while not stop.is_set():
        remaining = next_run - clock()
        if remaining <= 0:
            return "schedule"
        msg = commands.poll(min(remaining, 1.0))
        if msg is None:
            continue
        if msg.error():
            log.warning("commands topic error: %s", msg.error())
            continue
        try:
            command = parse_command(msg.value())
        except InvalidMessage as exc:
            log.warning("ignoring invalid command: %s", exc)
            continue
        since_last = clock() - last_poll_started
        if since_last < min_gap_seconds:
            log.info(
                "refresh requested by %s, but the last poll started %.0fs ago (minimum %ds); "
                "data is already fresh",
                command.requested_by,
                since_last,
                min_gap_seconds,
            )
            continue
        log.info("refresh requested by %s: polling now", command.requested_by)
        return "refresh"
    return "stop"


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
    # Listens for "refresh now" commands. "latest" = ignore requests made while we were down.
    commands = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": "twitch-poller-commands",
            "auto.offset.reset": "latest",
            "enable.auto.commit": True,
        }
    )
    commands.subscribe([settings.commands_topic])

    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())

    log.info(
        "polling every %ds or on request (min_viewers=%d, max_pages=%d)",
        settings.poll_interval_seconds,
        settings.min_viewers,
        settings.max_pages,
    )
    while not stop.is_set():
        started = time.monotonic()
        run = run_once(client, producer, settings)
        log.info(
            "snapshot %s: status=%s streams=%d pages=%d duplicates_dropped=%d",
            run["snapshot_id"],
            run["status"],
            run["streams_published"],
            run["pages_fetched"],
            run["duplicates_dropped"],
        )
        # Next scheduled poll is one interval after this one started (an on-demand
        # refresh resets the cadence). If a poll overran, the next starts right away.
        wait_for_next_poll(
            commands,
            stop,
            next_run=started + settings.poll_interval_seconds,
            last_poll_started=started,
            min_gap_seconds=settings.min_refresh_gap_seconds,
        )

    commands.close()
    producer.flush(10)
    log.info("producer stopped")
    return 0


if __name__ == "__main__":
    sys.exit(main())
