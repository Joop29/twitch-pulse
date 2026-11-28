import json
import uuid
from datetime import UTC, datetime

import pytest

from twitch_pulse.messages import (
    InvalidMessage,
    encode,
    parse_poll_run,
    parse_snapshot,
    poll_run_message,
    snapshot_message,
)

POLLED_AT = datetime(2026, 11, 28, 12, 0, tzinfo=UTC)
SNAPSHOT_ID = str(uuid.uuid4())


def twitch_stream(**overrides):
    stream = {
        "id": "123",
        "user_id": "456",
        "user_login": "someone",
        "user_name": "Someone",
        "game_id": "513143",
        "game_name": "Teamfight Tactics",
        "type": "live",
        "title": "climbing to challenger",
        "viewer_count": 1234,
        "started_at": "2026-11-28T09:30:00Z",
        "language": "en",
        "tags": ["English", "TFT"],
        "is_mature": False,
    }
    stream.update(overrides)
    return stream


def encoded_snapshot(**overrides):
    return encode(snapshot_message(twitch_stream(**overrides), SNAPSHOT_ID, POLLED_AT))


def test_snapshot_round_trip():
    row = parse_snapshot(encoded_snapshot())
    assert row.snapshot_id == SNAPSHOT_ID
    assert row.polled_at == POLLED_AT
    assert row.stream_id == "123"
    assert row.game_name == "Teamfight Tactics"
    assert row.viewer_count == 1234
    assert row.started_at == datetime(2026, 11, 28, 9, 30, tzinfo=UTC)
    assert row.tags == ["English", "TFT"]
    assert row.payload["title"] == "climbing to challenger"


def test_empty_game_becomes_null():
    row = parse_snapshot(encoded_snapshot(game_id="", game_name=""))
    assert row.game_id is None
    assert row.game_name is None


def test_missing_tags_becomes_empty_list():
    row = parse_snapshot(encoded_snapshot(tags=None))
    assert row.tags == []


@pytest.mark.parametrize(
    "value",
    [
        b"not json",
        b"[1, 2]",
        None,
        json.dumps({"schema_version": 99}).encode(),
    ],
)
def test_rejects_malformed_messages(value):
    with pytest.raises(InvalidMessage):
        parse_snapshot(value)


@pytest.mark.parametrize(
    "overrides",
    [
        {"viewer_count": -1},
        {"viewer_count": True},
        {"viewer_count": "100"},
        {"id": ""},
        {"started_at": "yesterday"},
        {"started_at": "2026-11-28T09:30:00"},  # no timezone
        {"tags": "English"},
    ],
)
def test_rejects_invalid_streams(overrides):
    with pytest.raises(InvalidMessage):
        parse_snapshot(encoded_snapshot(**overrides))


def test_rejects_bad_snapshot_id():
    msg = snapshot_message(twitch_stream(), "not-a-uuid", POLLED_AT)
    with pytest.raises(InvalidMessage, match="snapshot_id"):
        parse_snapshot(encode(msg))


def test_poll_run_round_trip():
    msg = poll_run_message(
        snapshot_id=SNAPSHOT_ID,
        polled_at=POLLED_AT,
        finished_at=POLLED_AT,
        status="partial",
        streams_published=10,
        pages_fetched=2,
        duplicates_dropped=1,
        error="rate limited",
    )
    row = parse_poll_run(encode(msg))
    assert row.status == "partial"
    assert row.streams_published == 10
    assert row.error == "rate limited"


def test_poll_run_rejects_unknown_status():
    msg = poll_run_message(
        snapshot_id=SNAPSHOT_ID,
        polled_at=POLLED_AT,
        finished_at=POLLED_AT,
        status="exploded",
        streams_published=0,
        pages_fetched=0,
        duplicates_dropped=0,
        error=None,
    )
    with pytest.raises(InvalidMessage):
        parse_poll_run(encode(msg))
