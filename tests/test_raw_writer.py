from __future__ import annotations

import json
import logging
from pathlib import Path

import pyarrow.parquet as pq
import pytest
from conftest import make_feature, ms, utc

from ingest.client import QueryResult
from ingest.raw_writer import RAW_SCHEMA, SchemaError, existing_versions, write_raw

INGESTED_AT = utc("2026-12-11T06:00:00")
SOURCE = "https://earthquake.usgs.gov/fdsnws/event/1/query?format=geojson"


def batch(*features) -> list[QueryResult]:
    return [QueryResult(features=list(features), source_url=SOURCE)]


def parquet_files(raw_dir: Path) -> list[Path]:
    return sorted(raw_dir.rglob("*.parquet"))


class TestLayout:
    def test_writes_one_file_partitioned_by_ingestion_date(self, tmp_path: Path):
        result = write_raw(batch(make_feature("us1"), make_feature("us2")), tmp_path, INGESTED_AT)

        assert result.written == 2
        assert result.path == (
            tmp_path / "ingestion_date=2026-12-11" / "run_20261211T060000000000Z.parquet"
        )
        assert parquet_files(tmp_path) == [result.path]

    def test_leaves_no_temporary_files(self, tmp_path: Path):
        write_raw(batch(make_feature("us1")), tmp_path, INGESTED_AT)

        assert [p.name for p in tmp_path.rglob("*") if p.is_file()] == [
            "run_20261211T060000000000Z.parquet"
        ]

    def test_never_overwrites_an_existing_file(self, tmp_path: Path):
        write_raw(batch(make_feature("us1")), tmp_path, INGESTED_AT)

        with pytest.raises(FileExistsError):
            write_raw(batch(make_feature("us2")), tmp_path, INGESTED_AT)


class TestColumns:
    def test_keeps_api_names_and_types_plus_ingestion_metadata(self, tmp_path: Path):
        feature = make_feature("us1", time="2026-12-01T10:00:00", updated="2026-12-01T10:05:00")

        result = write_raw(batch(feature), tmp_path, INGESTED_AT)
        table = pq.read_table(result.path)
        row = table.to_pylist()[0]

        assert table.schema.equals(RAW_SCHEMA)
        assert row["id"] == "us1"
        assert row["magType"] == "mb"
        assert row["time"] == ms("2026-12-01T10:00:00")
        assert row["updated"] == ms("2026-12-01T10:05:00")
        assert (row["longitude"], row["latitude"], row["depth"]) == (-99.1, 17.5, 35.2)
        assert row["source_url"] == SOURCE
        assert row["ingested_at"] == INGESTED_AT
        assert json.loads(row["feature_json"]) == feature

    def test_handles_nulls_and_missing_geometry(self, tmp_path: Path):
        deleted = make_feature("nn1", geometry=None, status="deleted", place=None, nst=None)

        result = write_raw(batch(deleted), tmp_path, INGESTED_AT)
        row = pq.read_table(result.path).to_pylist()[0]

        assert row["status"] == "deleted"
        assert row["place"] is None
        assert row["nst"] is None
        assert (row["longitude"], row["latitude"], row["depth"]) == (None, None, None)

    def test_accepts_integral_floats_for_integer_fields(self, tmp_path: Path):
        result = write_raw(batch(make_feature("us1", felt=12.0)), tmp_path, INGESTED_AT)

        assert pq.read_table(result.path).column("felt").to_pylist() == [12]

    def test_rejects_non_integral_values_for_integer_fields(self, tmp_path: Path):
        with pytest.raises(SchemaError, match="felt=2.5"):
            write_raw(batch(make_feature("us1", felt=2.5)), tmp_path, INGESTED_AT)
        assert parquet_files(tmp_path) == []

    def test_rejects_non_deleted_features_without_id(self, tmp_path: Path):
        feature = make_feature("us1")
        del feature["id"]

        with pytest.raises(SchemaError, match="without id"):
            write_raw(batch(feature), tmp_path, INGESTED_AT)

    def test_skips_deleted_features_with_empty_id(self, tmp_path: Path):
        # Shape seen in live responses: deleted, id "", and no net/code/ids to identify it.
        anonymous = make_feature("", status="deleted", net=None, code=None, ids=None)

        result = write_raw(batch(anonymous, make_feature("us1")), tmp_path, INGESTED_AT)

        assert (result.received, result.written, result.skipped_without_id) == (2, 1, 1)
        assert {key[0] for key in existing_versions(tmp_path)} == {"us1"}

    def test_warns_about_unknown_properties_and_keeps_them_in_json(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ):
        caplog.set_level(logging.WARNING)

        result = write_raw(batch(make_feature("us1", newField="x")), tmp_path, INGESTED_AT)

        assert "newField" in caplog.text
        row = pq.read_table(result.path).to_pylist()[0]
        assert json.loads(row["feature_json"])["properties"]["newField"] == "x"


class TestIdempotency:
    def test_rerunning_the_same_batch_writes_nothing(self, tmp_path: Path):
        features = [make_feature("us1"), make_feature("us2")]
        write_raw(batch(*features), tmp_path, INGESTED_AT)

        second = write_raw(batch(*features), tmp_path, utc("2026-12-11T07:00:00"))

        assert (second.received, second.written, second.path) == (2, 0, None)
        assert len(parquet_files(tmp_path)) == 1

    def test_appends_only_new_versions(self, tmp_path: Path):
        write_raw(batch(make_feature("us1"), make_feature("us2")), tmp_path, INGESTED_AT)
        revised = make_feature("us1", updated="2026-12-02T00:00:00", status="reviewed", mag=4.7)

        second = write_raw(
            batch(make_feature("us1"), revised, make_feature("us3")),
            tmp_path,
            utc("2026-12-12T06:00:00"),
        )

        assert second.written == 2
        assert existing_versions(tmp_path) == {
            ("us1", ms("2026-12-01T00:05:00")),
            ("us1", ms("2026-12-02T00:00:00")),
            ("us2", ms("2026-12-01T00:05:00")),
            ("us3", ms("2026-12-01T00:05:00")),
        }

    def test_drops_duplicates_across_windows_of_the_same_run(self, tmp_path: Path):
        # Adjacent windows share their boundary second, so one event can come back twice.
        feature = make_feature("us1")
        results = batch(feature) + batch(feature)

        result = write_raw(results, tmp_path, INGESTED_AT)

        assert (result.received, result.written) == (2, 1)
