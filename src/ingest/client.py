"""HTTP client for the USGS FDSN Event web service.

API behaviour this module relies on, verified against the live service (API version 2.9.0):

- A query that matches more than 20,000 events fails with HTTP 400.
- Time parameters have one-second precision: fractional seconds are ignored, and the
  `starttime`/`endtime` bounds are inclusive.
- `starttime` defaults to "now - 30 days" even when `updatedafter` is set, so every request
  must send an explicit `starttime` or revisions of older events are silently dropped.
- Deleted events are only returned with `includedeleted=true`, which requires
  `format=geojson` (or csv), also on the `count` method.
- An empty GeoJSON result is HTTP 200 with no features; the docs mention 204, so both are handled.
"""

from __future__ import annotations

import logging
import random
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx

BASE_URL = "https://earthquake.usgs.gov/fdsnws/event/1/"
USER_AGENT = "usgs-quake-pipeline/0.1"
SERVER_LIMIT = 20_000
# Headroom below SERVER_LIMIT: `count` and `query` are separate requests, so the number of
# matching events can grow between them.
DEFAULT_MAX_PER_QUERY = 15_000
RETRYABLE_STATUS = frozenset({429, 500, 502, 503, 504})

log = logging.getLogger(__name__)


class UsgsApiError(RuntimeError):
    """The API returned an error that retrying will not fix."""


@dataclass(frozen=True)
class QueryResult:
    """The events returned by one `query` request, and the URL that produced them."""

    features: list[dict[str, Any]]
    source_url: str


class UsgsClient:
    """Thin client over the `count` and `query` methods, with retries and backoff.

    Retries network errors, 429 and 5xx with exponential backoff and full jitter, honouring
    `Retry-After`. Other 4xx responses are deterministic, so they fail immediately.
    """

    def __init__(
        self,
        *,
        transport: httpx.BaseTransport | None = None,
        max_attempts: int = 5,
        backoff_base: float = 1.0,
        backoff_cap: float = 60.0,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._http = httpx.Client(
            base_url=BASE_URL,
            transport=transport,
            headers={"User-Agent": USER_AGENT},
            # Responses for large windows are several MB; reads can be slow.
            timeout=httpx.Timeout(60.0, connect=10.0),
            follow_redirects=True,
        )
        self._max_attempts = max_attempts
        self._backoff_base = backoff_base
        self._backoff_cap = backoff_cap
        self._sleep = sleep

    def __enter__(self) -> UsgsClient:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()

    def close(self) -> None:
        self._http.close()

    def count(self, params: dict[str, str]) -> int:
        response = self._get("count", params)
        if response.status_code == 204:
            return 0
        return int(response.json()["count"])

    def query(self, params: dict[str, str]) -> QueryResult:
        response = self._get("query", params)
        source_url = str(response.request.url)
        if response.status_code == 204:
            return QueryResult(features=[], source_url=source_url)
        return QueryResult(features=response.json()["features"], source_url=source_url)

    def _get(self, path: str, params: dict[str, str]) -> httpx.Response:
        for attempt in range(1, self._max_attempts + 1):
            is_last_attempt = attempt == self._max_attempts
            try:
                response = self._http.get(path, params=params)
            except httpx.TransportError as exc:
                if is_last_attempt:
                    raise
                delay = self._backoff(attempt)
                reason = type(exc).__name__
            else:
                if response.status_code not in RETRYABLE_STATUS:
                    if response.is_error:
                        body = response.text[:500].strip()
                        raise UsgsApiError(
                            f"HTTP {response.status_code} for {response.request.url}: {body}"
                        )
                    return response
                if is_last_attempt:
                    raise UsgsApiError(
                        f"HTTP {response.status_code} for {response.request.url} "
                        f"after {attempt} attempts"
                    )
                delay = self._retry_after(response) or self._backoff(attempt)
                reason = f"HTTP {response.status_code}"
            log.warning(
                "%s on attempt %d/%d, retrying in %.1fs", reason, attempt, self._max_attempts, delay
            )
            self._sleep(delay)
        raise AssertionError("unreachable")

    def _backoff(self, attempt: int) -> float:
        # Full jitter: spreads retries from many clients instead of synchronising them.
        ceiling = min(self._backoff_cap, self._backoff_base * 2 ** (attempt - 1))
        return random.uniform(0, ceiling)

    def _retry_after(self, response: httpx.Response) -> float | None:
        value = response.headers.get("Retry-After", "")
        # Only the delay-seconds form is supported; the HTTP-date form falls back to backoff.
        if not value.isdigit():
            return None
        return min(float(value), self._backoff_cap)


def format_time(moment: datetime) -> str:
    """Format a timezone-aware datetime the way the API reads it: UTC, whole seconds."""
    if moment.tzinfo is None:
        raise ValueError(f"naive datetime {moment!r}; pass a timezone-aware datetime")
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S")


def fetch_events(
    client: UsgsClient,
    *,
    start: datetime,
    end: datetime,
    updated_after: datetime | None = None,
    max_per_query: int = DEFAULT_MAX_PER_QUERY,
) -> Iterator[QueryResult]:
    """Yield every event with origin time in [start, end], optionally only those updated after
    `updated_after`, including deleted events.

    The time range is split in halves until each window matches at most `max_per_query`
    events, and each window is then fetched with a single request. One request per window is a
    consistent snapshot; offset paging over a result set that changes between pages can skip
    events. Adjacent windows share their boundary second, so an event can appear in two
    results: callers must deduplicate.
    """
    if not 0 < max_per_query <= SERVER_LIMIT:
        raise ValueError(f"max_per_query must be in (0, {SERVER_LIMIT}], got {max_per_query}")
    start = start.replace(microsecond=0)
    end = end.replace(microsecond=0)
    if start >= end:
        raise ValueError(f"start ({start}) must be before end ({end})")

    params = {
        "format": "geojson",
        "includedeleted": "true",
        "orderby": "time-asc",
        "starttime": format_time(start),
        "endtime": format_time(end),
    }
    if updated_after is not None:
        params["updatedafter"] = format_time(updated_after)

    matching = client.count(params)
    if matching == 0:
        return
    if matching > max_per_query:
        if end - start < timedelta(seconds=2):
            raise UsgsApiError(
                f"{matching} events between {start} and {end}; the window cannot be split further"
            )
        middle = (start + (end - start) / 2).replace(microsecond=0)
        log.info("Window %s..%s matches %d events; splitting", start, end, matching)
        yield from fetch_events(
            client,
            start=start,
            end=middle,
            updated_after=updated_after,
            max_per_query=max_per_query,
        )
        yield from fetch_events(
            client,
            start=middle,
            end=end,
            updated_after=updated_after,
            max_per_query=max_per_query,
        )
        return

    result = client.query(params)
    log.info("Fetched %d events for window %s..%s", len(result.features), start, end)
    yield result
