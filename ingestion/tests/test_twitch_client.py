import pytest
import requests

from twitch_pulse.twitch_client import FetchStats, TwitchAPIError, TwitchClient


class FakeResponse:
    def __init__(self, status_code=200, body=None, headers=None):
        self.status_code = status_code
        self._body = body or {}
        self.headers = headers or {}
        self.text = str(self._body)

    def json(self):
        return self._body


def token_response():
    return FakeResponse(200, {"access_token": "tok", "expires_in": 3600})


class FakeSession:
    def __init__(self, get_responses, post_responses=None):
        self.get_responses = list(get_responses)
        self.post_responses = list(post_responses or [])
        self.get_calls = []
        self.post_calls = 0

    def get(self, url, params=None, headers=None, timeout=None):
        self.get_calls.append(dict(params or {}))
        item = self.get_responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    def post(self, url, data=None, timeout=None):
        self.post_calls += 1
        return self.post_responses.pop(0) if self.post_responses else token_response()


def stream(id_, viewers):
    return {
        "id": str(id_),
        "user_id": f"u{id_}",
        "user_login": f"user{id_}",
        "viewer_count": viewers,
        "started_at": "2026-11-28T10:00:00Z",
    }


def page(streams, cursor=None):
    return FakeResponse(200, {"data": streams, "pagination": {"cursor": cursor} if cursor else {}})


def make_client(session, sleeps=None, now=1000.0):
    return TwitchClient(
        "id",
        "secret",
        session=session,
        sleep=(sleeps.append if sleeps is not None else lambda _s: None),
        clock=lambda: now,
    )


def test_stops_paging_once_viewers_drop_below_threshold():
    session = FakeSession([
        page([stream(1, 500), stream(2, 400)], cursor="a"),
        page([stream(3, 300), stream(4, 10)], cursor="b"),
        page([stream(5, 5)]),  # must never be requested
    ])
    stats = FetchStats()
    ids = [s["id"] for s in make_client(session).iter_live_streams(25, 10, stats)]

    assert ids == ["1", "2", "3"]
    assert stats.pages == 2
    assert session.get_calls[1]["after"] == "a"


def test_drops_streams_repeated_across_pages():
    session = FakeSession([
        page([stream(1, 500), stream(2, 400)], cursor="a"),
        page([stream(2, 400), stream(3, 300)]),
    ])
    stats = FetchStats()
    ids = [s["id"] for s in make_client(session).iter_live_streams(25, 10, stats)]

    assert ids == ["1", "2", "3"]
    assert stats.duplicates_dropped == 1


def test_respects_max_pages():
    session = FakeSession([page([stream(i, 1000 - i)], cursor=f"c{i}") for i in range(5)])
    ids = list(make_client(session).iter_live_streams(25, 2))
    assert len(ids) == 2
    assert len(session.get_calls) == 2


def test_refreshes_token_after_401():
    session = FakeSession([FakeResponse(401), page([stream(1, 100)])])
    ids = [s["id"] for s in make_client(session).iter_live_streams(25, 1)]
    assert ids == ["1"]
    assert session.post_calls == 2


def test_waits_for_rate_limit_reset_on_429():
    sleeps = []
    session = FakeSession([
        FakeResponse(429, headers={"Ratelimit-Reset": "1005"}),
        page([stream(1, 100)]),
    ])
    list(make_client(session, sleeps=sleeps, now=1000.0).iter_live_streams(25, 1))
    assert sleeps == [5.0]


def test_slows_down_when_remaining_budget_is_low():
    sleeps = []
    session = FakeSession([
        FakeResponse(
            200,
            {"data": [stream(1, 100)], "pagination": {}},
            headers={"Ratelimit-Remaining": "2", "Ratelimit-Reset": "1003"},
        )
    ])
    list(make_client(session, sleeps=sleeps, now=1000.0).iter_live_streams(25, 1))
    assert sleeps == [3.0]


def test_retries_server_errors_then_succeeds():
    sleeps = []
    session = FakeSession([
        FakeResponse(503),
        requests.ConnectionError("boom"),
        page([stream(1, 100)]),
    ])
    ids = list(make_client(session, sleeps=sleeps).iter_live_streams(25, 1))
    assert len(ids) == 1
    assert sleeps == [1, 2]


def test_gives_up_after_max_retries():
    session = FakeSession([FakeResponse(500)] * 10)
    with pytest.raises(TwitchAPIError):
        list(make_client(session).iter_live_streams(25, 1))


def test_bad_credentials_raise():
    session = FakeSession([], post_responses=[FakeResponse(403, {"message": "invalid client"})])
    with pytest.raises(TwitchAPIError, match="token request failed"):
        list(make_client(session).iter_live_streams(25, 1))
