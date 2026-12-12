"""Shared test helpers: GeoJSON feature builder and an in-memory fake of the USGS API."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest

from ingest.client import UsgsClient


def ms(iso: str) -> int:
    """Epoch milliseconds for an ISO-8601 UTC timestamp, as the API encodes `time`/`updated`."""
    return int(datetime.fromisoformat(iso).replace(tzinfo=UTC).timestamp() * 1000)


def utc(iso: str) -> datetime:
    return datetime.fromisoformat(iso).replace(tzinfo=UTC)


def make_feature(
    event_id: str,
    *,
    time: str = "2026-12-01T00:00:00",
    updated: str = "2026-12-01T00:05:00",
    geometry: dict[str, Any] | None | str = "default",
    **overrides: Any,
) -> dict[str, Any]:
    """A GeoJSON feature shaped like a real API response (all documented properties present)."""
    properties: dict[str, Any] = {
        "mag": 4.5,
        "place": "10 km N of Somewhere, Mexico",
        "time": ms(time),
        "updated": ms(updated),
        "tz": None,
        "url": f"https://earthquake.usgs.gov/earthquakes/eventpage/{event_id}",
        "detail": f"https://earthquake.usgs.gov/fdsnws/event/1/query?eventid={event_id}",
        "felt": None,
        "cdi": None,
        "mmi": None,
        "alert": None,
        "status": "reviewed",
        "tsunami": 0,
        "sig": 312,
        "net": "us",
        "code": event_id[2:],
        "ids": f",{event_id},",
        "sources": ",us,",
        "types": ",origin,phase-data,",
        "nst": 40,
        "dmin": 1.2,
        "rms": 0.8,
        "gap": 35,
        "magType": "mb",
        "type": "earthquake",
        "title": "M 4.5 - 10 km N of Somewhere, Mexico",
    }
    properties.update(overrides)
    if geometry == "default":
        geometry = {"type": "Point", "coordinates": [-99.1, 17.5, 35.2]}
    return {"type": "Feature", "properties": properties, "geometry": geometry, "id": event_id}


def _param_ms(params: httpx.QueryParams, name: str) -> int | None:
    value = params.get(name)
    if value is None:
        return None
    # Like the real API: one-second precision, UTC assumed.
    return int(datetime.fromisoformat(value).replace(tzinfo=UTC).timestamp()) * 1000


class FakeUsgs:
    """In-memory stand-in for the FDSN `count` and `query` methods.

    Filters like the live service: origin time within [starttime, endtime] (inclusive, whole
    seconds) and `updated` strictly after `updatedafter`. Records every request it receives.
    """

    def __init__(self, features: list[dict[str, Any]] | None = None) -> None:
        self.features = list(features or [])
        self.requests: list[httpx.Request] = []

    def handler(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        matching = self._matching(request.url.params)
        if request.url.path.endswith("/count"):
            return httpx.Response(200, json={"count": len(matching), "maxAllowed": 20000})
        if request.url.path.endswith("/query"):
            body = {
                "type": "FeatureCollection",
                "metadata": {"count": len(matching)},
                "features": matching,
            }
            return httpx.Response(200, content=json.dumps(body))
        return httpx.Response(404, text="unknown method")

    def queries(self) -> list[httpx.Request]:
        return [r for r in self.requests if r.url.path.endswith("/query")]

    def _matching(self, params: httpx.QueryParams) -> list[dict[str, Any]]:
        start = _param_ms(params, "starttime")
        end = _param_ms(params, "endtime")
        updated_after = _param_ms(params, "updatedafter")
        result = []
        for feature in self.features:
            props = feature["properties"]
            if start is not None and props["time"] < start:
                continue
            if end is not None and props["time"] > end:
                continue
            if updated_after is not None and props["updated"] <= updated_after:
                continue
            result.append(feature)
        return sorted(result, key=lambda f: f["properties"]["time"])


@pytest.fixture
def fake_usgs() -> FakeUsgs:
    return FakeUsgs()


@pytest.fixture
def client(fake_usgs: FakeUsgs) -> UsgsClient:
    return UsgsClient(transport=httpx.MockTransport(fake_usgs.handler), sleep=lambda _: None)
