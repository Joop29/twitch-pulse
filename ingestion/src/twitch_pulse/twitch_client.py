"""Minimal Twitch Helix API client.

Handles the parts that make real APIs annoying:
- app access tokens (client-credentials flow), refreshed before expiry or after a 401
- rate limits: slows down when Ratelimit-Remaining runs low, waits for Ratelimit-Reset on a 429
- retries with exponential backoff on network errors and 5xx responses
- cursor pagination, with de-duplication (viewer counts change while we page, so the
  same stream can show up on two pages)
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from typing import Any

import requests

log = logging.getLogger(__name__)

TOKEN_URL = "https://id.twitch.tv/oauth2/token"
API_BASE = "https://api.twitch.tv/helix"
PAGE_SIZE = 100  # Helix maximum
LOW_REMAINING_THRESHOLD = 5
MAX_WAIT_SECONDS = 60.0


class TwitchAPIError(RuntimeError):
    """The Twitch API returned an error we couldn't recover from."""


@dataclass
class FetchStats:
    pages: int = 0
    duplicates_dropped: int = 0


class TwitchClient:
    def __init__(
        self,
        client_id: str,
        client_secret: str,
        session: requests.Session | None = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.time,
        max_retries: int = 5,
    ) -> None:
        self.client_id = client_id
        self.client_secret = client_secret
        self.session = session or requests.Session()
        self.sleep = sleep
        self.clock = clock
        self.max_retries = max_retries
        self._token: str | None = None
        self._token_expires_at = 0.0

    # --- auth -----------------------------------------------------------------

    def _fetch_token(self) -> None:
        resp = self.session.post(
            TOKEN_URL,
            data={
                "client_id": self.client_id,
                "client_secret": self.client_secret,
                "grant_type": "client_credentials",
            },
            timeout=10,
        )
        if resp.status_code != 200:
            raise TwitchAPIError(f"token request failed: {resp.status_code} {resp.text[:200]}")
        body = resp.json()
        self._token = body["access_token"]
        # Refresh a minute early so a token never expires mid-snapshot.
        self._token_expires_at = self.clock() + float(body.get("expires_in", 3600)) - 60
        log.info("obtained Twitch app access token")

    def _headers(self) -> dict[str, str]:
        if self._token is None or self.clock() >= self._token_expires_at:
            self._fetch_token()
        return {"Client-Id": self.client_id, "Authorization": f"Bearer {self._token}"}

    # --- requests -------------------------------------------------------------

    def _wait_for_reset(self, resp: requests.Response, attempt: int) -> None:
        reset = resp.headers.get("Ratelimit-Reset")
        if reset is not None:
            delay = float(reset) - self.clock()
        else:
            delay = float(2**attempt)
        delay = min(max(delay, 1.0), MAX_WAIT_SECONDS)
        log.warning("rate limited by Twitch, waiting %.1fs", delay)
        self.sleep(delay)

    def get(self, path: str, params: dict[str, Any]) -> dict[str, Any]:
        refreshed_token = False
        for attempt in range(self.max_retries + 1):
            try:
                resp = self.session.get(
                    f"{API_BASE}/{path}", params=params, headers=self._headers(), timeout=10
                )
            except requests.RequestException as exc:
                if attempt == self.max_retries:
                    raise TwitchAPIError(f"GET {path} failed: {exc}") from exc
                self.sleep(min(2**attempt, 30))
                continue

            if resp.status_code == 200:
                remaining = resp.headers.get("Ratelimit-Remaining")
                if remaining is not None and int(remaining) <= LOW_REMAINING_THRESHOLD:
                    self._wait_for_reset(resp, attempt)
                return resp.json()
            if resp.status_code == 401 and not refreshed_token:
                log.info("token rejected, fetching a new one")
                self._token = None
                refreshed_token = True
                continue
            if resp.status_code == 429:
                self._wait_for_reset(resp, attempt)
                continue
            if resp.status_code >= 500 and attempt < self.max_retries:
                self.sleep(min(2**attempt, 30))
                continue
            raise TwitchAPIError(f"GET {path} failed: {resp.status_code} {resp.text[:200]}")

        raise TwitchAPIError(f"GET {path} still failing after {self.max_retries} retries")

    # --- endpoints ------------------------------------------------------------

    def iter_live_streams(
        self, min_viewers: int, max_pages: int, stats: FetchStats | None = None
    ) -> Iterator[dict[str, Any]]:
        """Yield live streams, most-watched first, until viewers drop below min_viewers.

        Helix returns streams sorted by viewer count, so once a page ends below the
        threshold there is nothing left worth fetching.
        """
        stats = stats if stats is not None else FetchStats()
        seen: set[str] = set()
        cursor: str | None = None

        for _ in range(max_pages):
            params: dict[str, Any] = {"first": PAGE_SIZE, "type": "live"}
            if cursor:
                params["after"] = cursor
            body = self.get("streams", params)
            stats.pages += 1

            data = body.get("data") or []
            for stream in data:
                if stream["id"] in seen:
                    stats.duplicates_dropped += 1
                    continue
                if int(stream.get("viewer_count", 0)) < min_viewers:
                    continue
                seen.add(stream["id"])
                yield stream

            cursor = (body.get("pagination") or {}).get("cursor")
            if not data or not cursor or int(data[-1].get("viewer_count", 0)) < min_viewers:
                return
