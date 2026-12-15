"""End to end: raw Parquet written by the ingest package -> dbt build -> marts.

Runs the real dbt project against a temporary data directory. Each test builds more than once
to check what incremental runs do with revisions, deletions, retired ids and stale versions.
"""

from __future__ import annotations

from datetime import datetime
from pathlib import Path

import duckdb
import pytest
from conftest import make_feature, utc
from dbt.cli.main import dbtRunner

from ingest.client import QueryResult
from ingest.pipeline import RAW_SUBDIR
from ingest.raw_writer import write_raw

pytestmark = pytest.mark.dbt

DBT_DIR = Path(__file__).resolve().parents[1] / "dbt"
SOURCE = "https://earthquake.usgs.gov/fdsnws/event/1/query"


@pytest.fixture
def data_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    directory = tmp_path / "data"
    monkeypatch.setenv("USGS_DATA_DIR", str(directory))
    return directory


def ingest(data_dir: Path, ingested_at: datetime, *features: dict) -> None:
    write_raw([QueryResult(list(features), SOURCE)], data_dir / RAW_SUBDIR, ingested_at)


def dbt_build(tmp_path: Path) -> None:
    result = dbtRunner().invoke(
        [
            "build",
            "--project-dir", str(DBT_DIR),
            "--profiles-dir", str(DBT_DIR),
            "--target-path", str(tmp_path / "target"),
            "--log-path", str(tmp_path / "logs"),
            "--no-partial-parse",
            "--quiet",
        ]
    )  # fmt: skip
    assert result.success, result.exception or result.result


def query(data_dir: Path, sql: str) -> list[tuple]:
    # Default (read-write) configuration on purpose: dbt-duckdb keeps its own connection to the
    # file open in this process, and DuckDB refuses a second one with a different configuration.
    with duckdb.connect(str(data_dir / "warehouse.duckdb")) as con:
        return con.sql(sql).fetchall()


def test_incremental_run_applies_revisions_deletions_and_retired_ids(data_dir, tmp_path):
    first_run = utc("2026-12-10T06:00:00")
    ingest(
        data_dir,
        first_run,
        make_feature("us1", time="2026-12-09T08:00:00", updated="2026-12-09T10:00:00",
                     mag=4.3, place="12 km S of Pinotepa Nacional, Mexico"),
        make_feature("nc1", time="2026-12-09T09:00:00", updated="2026-12-09T09:05:00",
                     mag=2.0, place="7 km NW of The Geysers, CA", status="automatic"),
        make_feature("aka1", time="2026-12-09T11:00:00", updated="2026-12-09T11:30:00",
                     mag=3.1, place="80 km SW of Adak, Alaska", ids=",aka1,"),
        make_feature("qb1", time="2026-12-09T12:00:00", updated="2026-12-09T12:10:00",
                     mag=1.5, place="10 km W of Stanton, Texas", type="quarry blast"),
        make_feature("nm1", time="2026-12-09T13:00:00", updated="2026-12-09T13:10:00",
                     mag=2.5, place="15 km SSE of Eunice, New Mexico"),
    )  # fmt: skip
    dbt_build(tmp_path)

    assert query(data_dir, "select count(*) from main.fct_earthquakes where is_current") == [(5,)]
    assert query(data_dir, "select event_id from main.mx_earthquakes") == [("us1",)]

    # Next day: us1 is revised, nc1 is deleted, and USGS makes us2 the preferred id of the
    # earthquake that was aka1. aka1 itself gets no new version: it just stops appearing.
    ingest(
        data_dir,
        utc("2026-12-11T06:00:00"),
        make_feature("us1", time="2026-12-09T08:00:00", updated="2026-12-10T15:00:00",
                     mag=4.6, place="12 km S of Pinotepa Nacional, Mexico"),
        make_feature("nc1", time="2026-12-09T09:00:00", updated="2026-12-10T16:00:00",
                     mag=None, place=None, status="deleted"),
        make_feature("us2", time="2026-12-09T11:00:01", updated="2026-12-10T17:00:00",
                     mag=3.3, place="81 km SW of Adak, Alaska", ids=",aka1,us2,"),
    )  # fmt: skip
    dbt_build(tmp_path)

    fct = dict(
        (row[0], row[1:])
        for row in query(
            data_dir,
            "select event_id, magnitude, is_current, is_deleted, superseded_by_event_id "
            "from main.fct_earthquakes",
        )
    )
    assert fct["us1"] == (4.6, True, False, None)
    assert fct["nc1"] == (None, False, True, None)
    assert fct["aka1"] == (3.1, False, False, "us2")
    assert fct["us2"] == (3.3, True, False, None)

    assert query(
        data_dir,
        "select region, event_count, max_magnitude from main.mart_daily_activity "
        "where activity_date = date '2026-12-09' order by region",
    ) == [("Alaska", 1, 3.3), ("Mexico", 1, 4.6), ("New Mexico", 1, 2.5)]
    assert query(data_dir, "select magnitude from main.mx_earthquakes") == [(4.6,)]


def test_running_dbt_twice_without_new_data_changes_nothing(data_dir, tmp_path):
    ingest(
        data_dir,
        utc("2026-12-10T06:00:00"),
        make_feature("us1", updated="2026-12-09T10:00:00", place="5 km N of Colima, Mexico"),
        make_feature("us2", updated="2026-12-09T11:00:00", place="5 km S of Adak, Alaska"),
    )
    dbt_build(tmp_path)
    before = query(data_dir, "select * from main.fct_earthquakes order by event_id")

    dbt_build(tmp_path)

    assert query(data_dir, "select * from main.fct_earthquakes order by event_id") == before


def test_merge_never_replaces_a_newer_version_with_an_older_one(data_dir, tmp_path):
    # Unreachable while the raw layer is append-only: staging always picks the newest version.
    # This simulates that guarantee breaking (a raw file removed to re-ingest a window) to show
    # that the merge guard keeps the table from going back in time.
    ingest(
        data_dir,
        utc("2026-12-10T06:00:00"),
        make_feature("us1", updated="2026-12-09T10:00:00", mag=4.3),
    )
    ingest(
        data_dir,
        utc("2026-12-11T06:00:00"),
        make_feature("us1", updated="2026-12-10T15:00:00", mag=4.6),
    )
    dbt_build(tmp_path)

    newest_file = sorted((data_dir / RAW_SUBDIR).rglob("*.parquet"))[-1]
    newest_file.unlink()
    ingest(
        data_dir,
        utc("2026-12-12T06:00:00"),
        make_feature("us1", updated="2026-12-09T12:00:00", mag=4.4),
    )
    dbt_build(tmp_path)

    assert query(data_dir, "select magnitude from main.fct_earthquakes") == [(4.6,)]
