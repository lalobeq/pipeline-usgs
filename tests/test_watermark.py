from __future__ import annotations

from pathlib import Path

from conftest import utc

from ingest.watermark import IngestionState, load_state, save_state


def test_missing_state_file_means_no_state(tmp_path: Path):
    assert load_state(tmp_path / "state.json") is None


def test_round_trips_timezone_aware_datetimes(tmp_path: Path):
    path = tmp_path / "state" / "usgs_events.json"
    state = IngestionState(
        watermark=utc("2026-12-11T06:00:00.123456"), origin_start=utc("2026-09-01T00:00:00")
    )

    save_state(path, state)

    assert load_state(path) == state
    assert [p.name for p in path.parent.iterdir()] == ["usgs_events.json"]
