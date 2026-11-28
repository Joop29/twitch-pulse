"""Message formats shared by the producer and the consumer.

Every message carries a schema_version so the format can change later without
breaking older messages still sitting in the topic. The consumer validates each
message; anything invalid goes to the dead-letter topic instead of the warehouse.
"""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

SCHEMA_VERSION = 1
REQUIRED_STREAM_FIELDS = ("id", "user_id", "user_login", "viewer_count", "started_at")
POLL_STATUSES = {"success", "partial", "failed"}
COMMANDS = {"refresh"}


class InvalidMessage(ValueError):
    """A message failed validation and should be dead-lettered."""


# --- building messages (producer side) -----------------------------------------


def snapshot_message(stream: dict[str, Any], snapshot_id: str, polled_at: datetime) -> dict:
    return {
        "schema_version": SCHEMA_VERSION,
        "snapshot_id": snapshot_id,
        "polled_at": polled_at.isoformat(),
        "stream": stream,
    }


def poll_run_message(
    *,
    snapshot_id: str,
    polled_at: datetime,
    finished_at: datetime,
    status: str,
    streams_published: int,
    pages_fetched: int,
    duplicates_dropped: int,
    error: str | None,
) -> dict:
    return {
        "schema_version": SCHEMA_VERSION,
        "snapshot_id": snapshot_id,
        "polled_at": polled_at.isoformat(),
        "finished_at": finished_at.isoformat(),
        "status": status,
        "streams_published": streams_published,
        "pages_fetched": pages_fetched,
        "duplicates_dropped": duplicates_dropped,
        "error": error,
    }


def command_message(command: str, requested_by: str, requested_at: datetime) -> dict:
    return {
        "schema_version": SCHEMA_VERSION,
        "command": command,
        "requested_by": requested_by,
        "requested_at": requested_at.isoformat(),
    }


def encode(message: dict) -> bytes:
    return json.dumps(message, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


# --- parsing messages (consumer side) ------------------------------------------


@dataclass(frozen=True)
class SnapshotRow:
    snapshot_id: str
    polled_at: datetime
    stream_id: str
    user_id: str
    user_login: str
    user_name: str | None
    game_id: str | None
    game_name: str | None
    title: str | None
    viewer_count: int
    started_at: datetime
    language: str | None
    tags: list[str] = field(default_factory=list)
    is_mature: bool = False
    payload: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class PollRunRow:
    snapshot_id: str
    polled_at: datetime
    finished_at: datetime
    status: str
    streams_published: int
    pages_fetched: int
    duplicates_dropped: int
    error: str | None


def _load(value: bytes | None) -> dict[str, Any]:
    if value is None:
        raise InvalidMessage("empty message")
    try:
        msg = json.loads(value)
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise InvalidMessage(f"not valid JSON: {exc}") from exc
    if not isinstance(msg, dict):
        raise InvalidMessage("message is not a JSON object")
    if msg.get("schema_version") != SCHEMA_VERSION:
        raise InvalidMessage(f"unsupported schema_version: {msg.get('schema_version')!r}")
    return msg


def _uuid(value: Any, name: str) -> str:
    try:
        return str(uuid.UUID(str(value)))
    except ValueError as exc:
        raise InvalidMessage(f"{name} is not a UUID: {value!r}") from exc


def _timestamp(value: Any, name: str) -> datetime:
    if not isinstance(value, str):
        raise InvalidMessage(f"{name} is missing or not a string")
    try:
        ts = datetime.fromisoformat(value)
    except ValueError as exc:
        raise InvalidMessage(f"{name} is not an ISO-8601 timestamp: {value!r}") from exc
    if ts.tzinfo is None:
        raise InvalidMessage(f"{name} has no timezone: {value!r}")
    return ts


def _non_negative_int(value: Any, name: str) -> int:
    # bool is a subclass of int in Python; reject it explicitly.
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise InvalidMessage(f"{name} must be a non-negative integer, got {value!r}")
    return value


def _optional_str(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def parse_snapshot(value: bytes | None) -> SnapshotRow:
    msg = _load(value)
    stream = msg.get("stream")
    if not isinstance(stream, dict):
        raise InvalidMessage("stream is missing or not an object")
    missing = [f for f in REQUIRED_STREAM_FIELDS if stream.get(f) in (None, "")]
    if missing:
        raise InvalidMessage(f"stream is missing fields: {', '.join(missing)}")

    tags = stream.get("tags") or []
    if not isinstance(tags, list):
        raise InvalidMessage("tags must be a list")

    return SnapshotRow(
        snapshot_id=_uuid(msg.get("snapshot_id"), "snapshot_id"),
        polled_at=_timestamp(msg.get("polled_at"), "polled_at"),
        stream_id=str(stream["id"]),
        user_id=str(stream["user_id"]),
        user_login=str(stream["user_login"]),
        user_name=_optional_str(stream.get("user_name")),
        game_id=_optional_str(stream.get("game_id")),
        game_name=_optional_str(stream.get("game_name")),
        title=_optional_str(stream.get("title")),
        viewer_count=_non_negative_int(stream["viewer_count"], "viewer_count"),
        started_at=_timestamp(stream["started_at"], "started_at"),
        language=_optional_str(stream.get("language")),
        tags=[str(t) for t in tags],
        is_mature=bool(stream.get("is_mature", False)),
        payload=stream,
    )


@dataclass(frozen=True)
class Command:
    command: str
    requested_by: str
    requested_at: datetime


def parse_command(value: bytes | None) -> Command:
    msg = _load(value)
    command = msg.get("command")
    if command not in COMMANDS:
        raise InvalidMessage(f"unknown command: {command!r}")
    return Command(
        command=command,
        requested_by=_optional_str(msg.get("requested_by")) or "unknown",
        requested_at=_timestamp(msg.get("requested_at"), "requested_at"),
    )


def parse_poll_run(value: bytes | None) -> PollRunRow:
    msg = _load(value)
    status = msg.get("status")
    if status not in POLL_STATUSES:
        raise InvalidMessage(f"unknown poll status: {status!r}")
    return PollRunRow(
        snapshot_id=_uuid(msg.get("snapshot_id"), "snapshot_id"),
        polled_at=_timestamp(msg.get("polled_at"), "polled_at"),
        finished_at=_timestamp(msg.get("finished_at"), "finished_at"),
        status=status,
        streams_published=_non_negative_int(msg.get("streams_published"), "streams_published"),
        pages_fetched=_non_negative_int(msg.get("pages_fetched"), "pages_fetched"),
        duplicates_dropped=_non_negative_int(msg.get("duplicates_dropped"), "duplicates_dropped"),
        error=_optional_str(msg.get("error")),
    )
