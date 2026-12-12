from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone

import httpx
import pytest
from conftest import FakeUsgs, make_feature, utc

from ingest.client import UsgsApiError, UsgsClient, fetch_events, format_time


def scripted_client(responses: list, sleeps: list[float], **kwargs) -> tuple[UsgsClient, list]:
    """A client whose transport replays `responses` in order (exceptions are raised)."""
    calls: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        item = responses[len(calls) - 1]
        if isinstance(item, Exception):
            raise item
        return item

    client = UsgsClient(transport=httpx.MockTransport(handler), sleep=sleeps.append, **kwargs)
    return client, calls


def count_response(n: int) -> httpx.Response:
    return httpx.Response(200, json={"count": n, "maxAllowed": 20000})


class TestRetries:
    def test_retries_server_errors_then_succeeds(self):
        sleeps: list[float] = []
        client, calls = scripted_client(
            [httpx.Response(503), httpx.Response(502), count_response(7)], sleeps, backoff_base=1.0
        )

        assert client.count({}) == 7
        assert len(calls) == 3
        # Full jitter: each delay is somewhere in [0, base * 2^(attempt-1)].
        assert 0 <= sleeps[0] <= 1.0
        assert 0 <= sleeps[1] <= 2.0

    def test_retries_network_errors(self):
        sleeps: list[float] = []
        client, calls = scripted_client(
            [httpx.ConnectError("connection refused"), count_response(3)], sleeps
        )

        assert client.count({}) == 3
        assert len(calls) == 2

    def test_honours_retry_after_header(self):
        sleeps: list[float] = []
        client, _ = scripted_client(
            [httpx.Response(429, headers={"Retry-After": "7"}), count_response(1)], sleeps
        )

        client.count({})

        assert sleeps == [7.0]

    def test_does_not_retry_client_errors(self):
        body = "Error 400: Bad Request\n\n25000 matching events exceeds search limit of 20000."
        sleeps: list[float] = []
        client, calls = scripted_client([httpx.Response(400, text=body)], sleeps)

        with pytest.raises(UsgsApiError, match="exceeds search limit"):
            client.count({})
        assert len(calls) == 1
        assert sleeps == []

    def test_gives_up_after_max_attempts(self):
        sleeps: list[float] = []
        client, calls = scripted_client([httpx.Response(503)] * 3, sleeps, max_attempts=3)

        with pytest.raises(UsgsApiError, match="after 3 attempts"):
            client.count({})
        assert len(calls) == 3
        assert len(sleeps) == 2

    def test_reraises_network_error_after_max_attempts(self):
        client, _ = scripted_client([httpx.ReadTimeout("slow")] * 2, [], max_attempts=2)

        with pytest.raises(httpx.ReadTimeout):
            client.count({})


class TestResponses:
    def test_no_content_means_no_events(self):
        client, _ = scripted_client([httpx.Response(204), httpx.Response(204)], [])

        assert client.count({}) == 0
        assert client.query({}).features == []

    def test_sends_identifying_user_agent(self):
        client, calls = scripted_client([count_response(0)], [])

        client.count({})

        assert calls[0].headers["User-Agent"].startswith("usgs-quake-pipeline/")


class TestFormatTime:
    def test_converts_to_utc_and_drops_fractional_seconds(self):
        moment = datetime(2026, 12, 1, 18, 30, 15, 999_000, tzinfo=timezone(timedelta(hours=-6)))

        assert format_time(moment) == "2026-12-02T00:30:15"

    def test_rejects_naive_datetimes(self):
        with pytest.raises(ValueError, match="naive"):
            format_time(datetime(2026, 12, 1))


class TestFetchEvents:
    def test_sends_explicit_starttime_and_includes_deleted_events(
        self, client: UsgsClient, fake_usgs: FakeUsgs
    ):
        fake_usgs.features = [
            make_feature("us1", time="2026-12-01T04:00:00", updated="2026-12-01T10:00:00")
        ]

        list(
            fetch_events(
                client,
                start=utc("2026-12-01T00:00:00"),
                end=utc("2026-12-02T00:00:00"),
                updated_after=utc("2026-12-01T05:00:00"),
            )
        )

        params = fake_usgs.queries()[0].url.params
        assert params["starttime"] == "2026-12-01T00:00:00"
        assert params["endtime"] == "2026-12-02T00:00:00"
        assert params["updatedafter"] == "2026-12-01T05:00:00"
        assert params["includedeleted"] == "true"
        assert params["format"] == "geojson"

    def test_skips_query_when_window_is_empty(self, client: UsgsClient, fake_usgs: FakeUsgs):
        results = list(
            fetch_events(client, start=utc("2026-12-01T00:00:00"), end=utc("2026-12-02T00:00:00"))
        )

        assert results == []
        assert fake_usgs.queries() == []

    def test_splits_windows_until_each_fits_the_limit(
        self, client: UsgsClient, fake_usgs: FakeUsgs
    ):
        fake_usgs.features = [
            make_feature(f"us{hour}", time=f"2026-12-01T{hour:02d}:30:00") for hour in range(10)
        ]

        results = list(
            fetch_events(
                client,
                start=utc("2026-12-01T00:00:00"),
                end=utc("2026-12-01T10:00:00"),
                max_per_query=3,
            )
        )

        assert all(len(r.features) <= 3 for r in results)
        assert len(results) > 1
        fetched = {f["id"] for r in results for f in r.features}
        assert fetched == {f"us{hour}" for hour in range(10)}

    def test_fails_when_one_second_holds_too_many_events(
        self, client: UsgsClient, fake_usgs: FakeUsgs
    ):
        fake_usgs.features = [make_feature(f"us{i}", time="2026-12-01T00:00:00") for i in range(5)]

        with pytest.raises(UsgsApiError, match="cannot be split"):
            list(
                fetch_events(
                    client,
                    start=utc("2026-12-01T00:00:00"),
                    end=utc("2026-12-01T00:00:01"),
                    max_per_query=3,
                )
            )

    def test_rejects_empty_or_inverted_range(self, client: UsgsClient):
        moment = datetime(2026, 12, 1, tzinfo=UTC)
        with pytest.raises(ValueError, match="must be before"):
            list(fetch_events(client, start=moment, end=moment))
