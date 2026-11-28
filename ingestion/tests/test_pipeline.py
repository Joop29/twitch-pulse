"""Producer and consumer logic, tested with in-memory fakes (no Kafka or Postgres needed)."""

import json
import uuid
from contextlib import contextmanager
from datetime import UTC, datetime

from twitch_pulse.config import Settings
from twitch_pulse.consumer import Loader
from twitch_pulse.messages import encode, parse_poll_run, snapshot_message
from twitch_pulse.producer import run_once
from twitch_pulse.twitch_client import TwitchAPIError

SETTINGS = Settings()
NOW = datetime(2026, 11, 28, 12, 0, tzinfo=UTC)


class FakeProducer:
    def __init__(self):
        self.messages = []

    def produce(self, topic, key=None, value=None, on_delivery=None, headers=None):
        self.messages.append({"topic": topic, "key": key, "value": value, "headers": headers})

    def poll(self, _timeout=0):
        return 0

    def flush(self, _timeout=None):
        return 0

    def on(self, topic):
        return [m for m in self.messages if m["topic"] == topic]


class FakeTwitch:
    def __init__(self, streams, fail_after=None):
        self.streams = streams
        self.fail_after = fail_after

    def iter_live_streams(self, min_viewers, max_pages, stats):
        stats.pages = 1
        for i, s in enumerate(self.streams):
            if self.fail_after is not None and i == self.fail_after:
                raise TwitchAPIError("rate limited")
            yield s


def stream(id_, viewers=100):
    return {
        "id": str(id_),
        "user_id": f"u{id_}",
        "user_login": f"user{id_}",
        "viewer_count": viewers,
        "started_at": "2026-11-28T10:00:00Z",
    }


def test_run_once_publishes_streams_and_a_poll_summary():
    producer = FakeProducer()
    run = run_once(FakeTwitch([stream(1), stream(2)]), producer, SETTINGS, now=lambda: NOW)

    snapshots = producer.on(SETTINGS.snapshots_topic)
    assert [m["key"] for m in snapshots] == [b"1", b"2"]
    ids = {json.loads(m["value"])["snapshot_id"] for m in snapshots}
    assert ids == {run["snapshot_id"]}  # whole snapshot shares one id

    [summary] = producer.on(SETTINGS.poll_runs_topic)
    parsed = parse_poll_run(summary["value"])
    assert parsed.status == "success"
    assert parsed.streams_published == 2


def test_run_once_marks_partial_when_api_fails_midway():
    producer = FakeProducer()
    run = run_once(
        FakeTwitch([stream(1), stream(2), stream(3)], fail_after=2),
        producer,
        SETTINGS,
        now=lambda: NOW,
    )
    assert run["status"] == "partial"
    assert run["streams_published"] == 2
    assert run["error"] == "rate limited"


def test_run_once_marks_failed_when_nothing_was_fetched():
    run = run_once(FakeTwitch([stream(1)], fail_after=0), FakeProducer(), SETTINGS, now=lambda: NOW)
    assert run["status"] == "failed"


# --- consumer -----------------------------------------------------------------


class FakeMessage:
    def __init__(self, topic, value, offset=0):
        self._topic, self._value, self._offset = topic, value, offset

    def error(self):
        return None

    def topic(self):
        return self._topic

    def value(self):
        return self._value

    def key(self):
        return b"k"

    def partition(self):
        return 0

    def offset(self):
        return self._offset


class FakeCursor:
    def __init__(self, log):
        self.log = log

    def executemany(self, sql, rows):
        self.log.append((sql, list(rows)))

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class FakeConn:
    def __init__(self):
        self.executed = []
        self.transactions = 0

    @contextmanager
    def transaction(self):
        self.transactions += 1
        yield

    def cursor(self):
        return FakeCursor(self.executed)


def test_loader_writes_valid_rows_and_dead_letters_bad_ones():
    good = encode(snapshot_message(stream(1), str(uuid.uuid4()), NOW))
    bad = b'{"schema_version": 1, "stream": {"id": "2"}}'
    conn, dlq = FakeConn(), FakeProducer()

    loaded, runs, dead = Loader(conn, dlq, SETTINGS).load([
        FakeMessage(SETTINGS.snapshots_topic, good, offset=10),
        FakeMessage(SETTINGS.snapshots_topic, bad, offset=11),
    ])

    assert (loaded, runs, dead) == (1, 0, 1)
    assert conn.transactions == 1
    [(sql, rows)] = conn.executed
    assert "raw.stream_snapshots" in sql
    assert rows[0][2] == "1"  # stream_id
    assert rows[0][-1] == 10  # kafka offset kept for lineage

    [parked] = dlq.on(SETTINGS.dlq_topic)
    assert parked["value"] == bad
    headers = dict(parked["headers"])
    assert b"missing fields" in headers["error"]
    assert headers["source_offset"] == b"11"
