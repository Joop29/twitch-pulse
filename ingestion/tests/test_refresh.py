"""On-demand refresh: the producer's wait loop and the command message format."""

import threading
from datetime import UTC, datetime

import pytest

from twitch_pulse.messages import InvalidMessage, command_message, encode, parse_command
from twitch_pulse.producer import wait_for_next_poll

NOW = datetime(2026, 11, 29, 12, 0, tzinfo=UTC)


class FakeClock:
    def __init__(self, start=0.0):
        self.t = start

    def __call__(self):
        return self.t


class FakeMsg:
    def __init__(self, value):
        self._value = value

    def error(self):
        return None

    def value(self):
        return self._value


class FakeCommands:
    """Hands out queued messages; an empty poll lets the clock run for the timeout."""

    def __init__(self, clock, messages):
        self.clock = clock
        self.messages = list(messages)

    def poll(self, timeout):
        if self.messages:
            at, msg = self.messages[0]
            if self.clock.t >= at:
                self.messages.pop(0)
                return msg
        self.clock.t += timeout
        return None


def refresh(by="dashboard"):
    return FakeMsg(encode(command_message("refresh", by, NOW)))


def wait(clock, messages, next_run=180.0, last=0.0, gap=60.0, stop=None):
    return wait_for_next_poll(
        FakeCommands(clock, messages),
        stop or threading.Event(),
        next_run=next_run,
        last_poll_started=last,
        min_gap_seconds=gap,
        clock=clock,
    )


def test_waits_for_the_schedule_when_nothing_is_requested():
    clock = FakeClock()
    assert wait(clock, []) == "schedule"
    assert clock.t >= 180


def test_refresh_request_triggers_an_early_poll():
    clock = FakeClock()
    assert wait(clock, [(90, refresh())]) == "refresh"
    assert 90 <= clock.t < 180


def test_refresh_right_after_a_poll_is_ignored():
    # requested 20s after the last poll (cooldown is 60s): keep waiting for the schedule
    clock = FakeClock()
    assert wait(clock, [(20, refresh())]) == "schedule"


def test_invalid_commands_are_ignored():
    clock = FakeClock()
    bad = [(90, FakeMsg(b"not json")), (95, FakeMsg(b'{"schema_version": 1, "command": "rm"}'))]
    assert wait(clock, bad) == "schedule"


def test_stop_wins():
    stop = threading.Event()
    stop.set()
    assert wait(FakeClock(), [(0, refresh())], stop=stop) == "stop"


def test_command_round_trip():
    cmd = parse_command(encode(command_message("refresh", "dashboard", NOW)))
    assert (cmd.command, cmd.requested_by, cmd.requested_at) == ("refresh", "dashboard", NOW)


def test_unknown_command_rejected():
    with pytest.raises(InvalidMessage):
        parse_command(encode(command_message("drop_tables", "someone", NOW)))
