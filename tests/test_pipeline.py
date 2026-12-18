from __future__ import annotations

from datetime import timedelta
from pathlib import Path

import httpx
import pytest
from conftest import FakeUsgs, make_feature, ms, utc

from ingest.client import UsgsApiError, UsgsClient
from ingest.pipeline import (
    RAW_SUBDIR,
    STATE_FILE,
    MissingStateError,
    NotInitializedError,
    ScopeGapError,
    run_backfill,
    run_incremental,
)
from ingest.raw_writer import existing_versions
from ingest.watermark import IngestionState, load_state, save_state

BACKFILL_RUN = utc("2026-12-10T06:00:00")
INCREMENTAL_RUN = utc("2026-12-11T06:00:00")


def backfill_september_to_december(client: UsgsClient, data_dir: Path):
    return run_backfill(
        client,
        data_dir,
        start=utc("2026-09-01T00:00:00"),
        end=utc("2026-12-10T00:00:00"),
        run_started_at=BACKFILL_RUN,
    )


class TestBackfill:
    def test_loads_events_in_origin_range_and_creates_state_at_end_of_range(
        self, client: UsgsClient, fake_usgs: FakeUsgs, tmp_path: Path
    ):
        fake_usgs.features = [
            make_feature("us_before", time="2026-08-31T23:59:59"),
            make_feature("us_in", time="2026-10-15T12:00:00"),
        ]

        summary = backfill_september_to_december(client, tmp_path)

        assert summary.write.written == 1
        assert {key[0] for key in existing_versions(tmp_path / RAW_SUBDIR)} == {"us_in"}
        assert load_state(tmp_path / STATE_FILE) == IngestionState(
            watermark=utc("2026-12-10T00:00:00"), origin_start=utc("2026-09-01T00:00:00")
        )

    def test_watermark_is_run_start_when_range_ends_in_the_future(
        self, client: UsgsClient, tmp_path: Path
    ):
        summary = run_backfill(
            client,
            tmp_path,
            start=utc("2026-12-01T00:00:00"),
            end=utc("2026-12-31T00:00:00"),
            run_started_at=BACKFILL_RUN,
        )

        assert summary.state.watermark == BACKFILL_RUN

    def test_rejects_backfill_that_would_leave_a_gap(
        self, client: UsgsClient, fake_usgs: FakeUsgs, tmp_path: Path
    ):
        backfill_september_to_december(client, tmp_path)

        with pytest.raises(ScopeGapError, match="no gap"):
            run_backfill(
                client,
                tmp_path,
                start=utc("2026-07-01T00:00:00"),
                end=utc("2026-07-31T00:00:00"),
                run_started_at=INCREMENTAL_RUN,
            )
        assert load_state(tmp_path / STATE_FILE).origin_start == utc("2026-09-01T00:00:00")

    def test_keeps_existing_watermark_and_widens_origin_start(
        self, client: UsgsClient, tmp_path: Path
    ):
        existing = IngestionState(
            watermark=utc("2026-12-09T06:00:00"), origin_start=utc("2026-10-01T00:00:00")
        )
        save_state(tmp_path / STATE_FILE, existing)

        summary = backfill_september_to_december(client, tmp_path)

        assert summary.state == IngestionState(
            watermark=utc("2026-12-09T06:00:00"), origin_start=utc("2026-09-01T00:00:00")
        )


class TestIncremental:
    def test_without_any_data_it_is_not_initialized(self, client: UsgsClient, tmp_path: Path):
        with pytest.raises(NotInitializedError, match="backfill"):
            run_incremental(client, tmp_path)

    def test_raw_data_without_state_is_a_broken_installation(
        self, client: UsgsClient, fake_usgs: FakeUsgs, tmp_path: Path
    ):
        fake_usgs.features = [make_feature("us1", time="2026-10-15T12:00:00")]
        backfill_september_to_december(client, tmp_path)
        (tmp_path / STATE_FILE).unlink()

        with pytest.raises(MissingStateError, match="state file"):
            run_incremental(client, tmp_path)

    def test_fetches_updates_since_watermark_minus_lookback_for_whole_scope(
        self, client: UsgsClient, fake_usgs: FakeUsgs, tmp_path: Path
    ):
        backfill_september_to_december(client, tmp_path)
        fake_usgs.requests.clear()

        run_incremental(
            client, tmp_path, lookback=timedelta(minutes=30), run_started_at=INCREMENTAL_RUN
        )

        params = fake_usgs.requests[0].url.params
        assert params["updatedafter"] == "2026-12-09T23:30:00"
        assert params["starttime"] == "2026-09-01T00:00:00"
        assert params["endtime"] == "2026-12-11T06:00:00"

    def test_first_incremental_covers_events_between_backfill_end_and_run_start(
        self, client: UsgsClient, fake_usgs: FakeUsgs, tmp_path: Path
    ):
        # Regression: found against the live API. The backfill ends at 00:00 but runs at 06:00;
        # an event at 03:00, last updated at 03:05, is in neither the backfill nor an
        # incremental that only looks one hour before the backfill's run start.
        fake_usgs.features = [
            make_feature("us_gap", time="2026-12-10T03:00:00", updated="2026-12-10T03:05:00")
        ]
        backfill_september_to_december(client, tmp_path)

        summary = run_incremental(client, tmp_path, run_started_at=INCREMENTAL_RUN)

        assert summary.write.written == 1
        assert {key[0] for key in existing_versions(tmp_path / RAW_SUBDIR)} == {"us_gap"}

    def test_captures_new_events_and_revisions_of_old_ones(
        self, client: UsgsClient, fake_usgs: FakeUsgs, tmp_path: Path
    ):
        fake_usgs.features = [
            make_feature("us_old", time="2026-09-20T00:00:00", updated="2026-09-20T00:10:00")
        ]
        backfill_september_to_december(client, tmp_path)
        fake_usgs.features = [
            make_feature(
                "us_old", time="2026-09-20T00:00:00", updated="2026-12-10T20:00:00", mag=5.1
            ),
            make_feature("us_new", time="2026-12-10T19:00:00", updated="2026-12-10T19:05:00"),
        ]

        summary = run_incremental(client, tmp_path, run_started_at=INCREMENTAL_RUN)

        assert summary.write.written == 2
        assert summary.state.watermark == INCREMENTAL_RUN
        assert existing_versions(tmp_path / RAW_SUBDIR) == {
            ("us_old", ms("2026-09-20T00:10:00")),
            ("us_old", ms("2026-12-10T20:00:00")),
            ("us_new", ms("2026-12-10T19:05:00")),
        }

    def test_running_twice_does_not_duplicate_data(
        self, client: UsgsClient, fake_usgs: FakeUsgs, tmp_path: Path
    ):
        backfill_september_to_december(client, tmp_path)
        fake_usgs.features = [
            make_feature("us_new", time="2026-12-11T05:40:00", updated="2026-12-11T05:45:00")
        ]
        run_incremental(client, tmp_path, run_started_at=INCREMENTAL_RUN)

        # The lookback makes the second run re-fetch the same version; it must not be re-written.
        second = run_incremental(
            client, tmp_path, run_started_at=INCREMENTAL_RUN + timedelta(minutes=5)
        )

        assert (second.write.received, second.write.written) == (1, 0)
        assert len(list((tmp_path / RAW_SUBDIR).rglob("*.parquet"))) == 1

    def test_watermark_does_not_advance_when_the_run_fails(
        self, fake_usgs: FakeUsgs, tmp_path: Path
    ):
        save_state(
            tmp_path / STATE_FILE,
            IngestionState(watermark=BACKFILL_RUN, origin_start=utc("2026-09-01T00:00:00")),
        )
        fake_usgs.features = [make_feature("us1", updated="2026-12-10T20:00:00")]

        def failing_query(request: httpx.Request) -> httpx.Response:
            if request.url.path.endswith("/query"):
                return httpx.Response(400, text="Error 400: Bad Request")
            return fake_usgs.handler(request)

        client = UsgsClient(transport=httpx.MockTransport(failing_query), sleep=lambda _: None)
        with pytest.raises(UsgsApiError):
            run_incremental(client, tmp_path, run_started_at=INCREMENTAL_RUN)

        assert load_state(tmp_path / STATE_FILE).watermark == BACKFILL_RUN
        assert list((tmp_path / RAW_SUBDIR).rglob("*.parquet")) == []

    def test_explicit_updated_after_replaces_watermark_without_lookback(
        self, client: UsgsClient, fake_usgs: FakeUsgs, tmp_path: Path
    ):
        backfill_september_to_december(client, tmp_path)
        fake_usgs.requests.clear()

        run_incremental(
            client,
            tmp_path,
            updated_after=utc("2026-11-01T00:00:00"),
            run_started_at=INCREMENTAL_RUN,
        )

        assert fake_usgs.requests[0].url.params["updatedafter"] == "2026-11-01T00:00:00"
