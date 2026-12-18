from __future__ import annotations

import logging
from pathlib import Path

import httpx
import pytest
from conftest import FakeUsgs, make_feature

from ingest import cli
from ingest.client import UsgsClient
from ingest.pipeline import RAW_SUBDIR, STATE_FILE


@pytest.fixture
def fake_api(monkeypatch: pytest.MonkeyPatch) -> FakeUsgs:
    fake = FakeUsgs()
    monkeypatch.setattr(
        cli,
        "UsgsClient",
        lambda: UsgsClient(transport=httpx.MockTransport(fake.handler), sleep=lambda _: None),
    )
    return fake


def raw_files(data_dir: Path) -> list[Path]:
    return sorted((data_dir / RAW_SUBDIR).rglob("*.parquet"))


def test_backfill_then_incremental(fake_api: FakeUsgs, tmp_path: Path):
    fake_api.features = [make_feature("us1", time="2026-12-01T10:00:00")]

    backfill = ["backfill", "--start", "2026-12-01", "--end", "2026-12-02"]

    assert cli.main(["--data-dir", str(tmp_path), *backfill]) == 0
    assert len(raw_files(tmp_path)) == 1
    assert (tmp_path / STATE_FILE).exists()

    # A revision published after the backfill started.
    fake_api.features.append(
        make_feature("us1", time="2026-12-01T10:00:00", updated="2099-01-01T00:00:00")
    )
    assert cli.main(["--data-dir", str(tmp_path), "incremental"]) == 0
    assert len(raw_files(tmp_path)) == 2


def test_incremental_before_any_backfill_exits_not_initialized(
    fake_api: FakeUsgs, tmp_path: Path, caplog: pytest.LogCaptureFixture
):
    caplog.set_level(logging.WARNING)

    assert cli.main(["--data-dir", str(tmp_path), "incremental"]) == cli.EXIT_NOT_INITIALIZED == 3
    assert "backfill" in caplog.text


def test_incremental_with_raw_data_but_no_state_fails(fake_api: FakeUsgs, tmp_path: Path):
    fake_api.features = [make_feature("us1", time="2026-12-01T10:00:00")]
    cli.main(
        ["--data-dir", str(tmp_path), "backfill", "--start", "2026-12-01", "--end", "2026-12-02"]
    )
    (tmp_path / STATE_FILE).unlink()

    assert cli.main(["--data-dir", str(tmp_path), "incremental"]) == cli.EXIT_FAILED == 1


def test_rejects_start_after_end(tmp_path: Path):
    with pytest.raises(SystemExit) as exc:
        cli.main(["backfill", "--start", "2026-12-02", "--end", "2026-12-01"])
    assert exc.value.code == 2


def test_dates_without_offset_are_utc():
    assert cli.parse_utc("2026-12-01").isoformat() == "2026-12-01T00:00:00+00:00"
    assert cli.parse_utc("2026-12-01T00:00:00-06:00").isoformat() == "2026-12-01T06:00:00+00:00"
