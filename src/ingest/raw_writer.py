"""Append-only Parquet raw layer for USGS events.

Layout (Hive-style partitions, readable directly by DuckDB):

    <raw_dir>/ingestion_date=YYYY-MM-DD/run_<ingested_at>.parquet

Each row is one *version* of an event, identified by (id, updated). A version that is already
in the raw layer is never written again, so re-running an extraction, or overlapping windows,
does not create duplicates. Files are never modified or overwritten once written.

Columns keep the API's names and JSON types (`time` and `updated` stay as epoch milliseconds);
renaming and casting belong to the staging layer. `feature_json` keeps the full original
feature, because the API only serves the current version of an event: a revision we captured
cannot be fetched again, so the raw layer must not lose any field.
"""

from __future__ import annotations

import json
import logging
import os
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

from ingest.client import QueryResult

log = logging.getLogger(__name__)

# Feature properties, with the types documented in the GeoJSON summary format.
PROPERTY_FIELDS: list[tuple[str, pa.DataType]] = [
    ("mag", pa.float64()),
    ("place", pa.string()),
    ("time", pa.int64()),
    ("updated", pa.int64()),
    ("tz", pa.int64()),
    ("url", pa.string()),
    ("detail", pa.string()),
    ("felt", pa.int64()),
    ("cdi", pa.float64()),
    ("mmi", pa.float64()),
    ("alert", pa.string()),
    ("status", pa.string()),
    ("tsunami", pa.int64()),
    ("sig", pa.int64()),
    ("net", pa.string()),
    ("code", pa.string()),
    ("ids", pa.string()),
    ("sources", pa.string()),
    ("types", pa.string()),
    ("nst", pa.int64()),
    ("dmin", pa.float64()),
    ("rms", pa.float64()),
    ("gap", pa.float64()),
    ("magType", pa.string()),
    ("type", pa.string()),
    ("title", pa.string()),
]
KNOWN_PROPERTIES = frozenset(name for name, _ in PROPERTY_FIELDS)
INTEGER_PROPERTIES = frozenset(
    name for name, dtype in PROPERTY_FIELDS if pa.types.is_integer(dtype)
)

RAW_SCHEMA = pa.schema(
    [
        ("id", pa.string()),
        *PROPERTY_FIELDS,
        # geometry.coordinates is [longitude, latitude, depth_km]
        ("longitude", pa.float64()),
        ("latitude", pa.float64()),
        ("depth", pa.float64()),
        ("feature_json", pa.string()),
        ("source_url", pa.string()),
        ("ingested_at", pa.timestamp("us", tz="UTC")),
    ]
)


class SchemaError(ValueError):
    """A feature does not match the documented API contract."""


@dataclass(frozen=True)
class WriteResult:
    received: int
    written: int
    path: Path | None
    skipped_without_id: int = 0


def write_raw(results: Iterable[QueryResult], raw_dir: Path, ingested_at: datetime) -> WriteResult:
    """Append the event versions in `results` that are not already in `raw_dir`.

    All rows go to a single new file, written to a hidden temporary name and then renamed, so
    readers never see a partial file. If anything fails, nothing is written.
    """
    if ingested_at.tzinfo is None:
        raise ValueError("ingested_at must be timezone-aware")
    ingested_at = ingested_at.astimezone(UTC)

    seen = existing_versions(raw_dir)
    rows: list[dict[str, Any]] = []
    received = 0
    skipped = 0
    unknown: set[str] = set()
    for result in results:
        for feature in result.features:
            received += 1
            if _is_deleted_without_id(feature):
                skipped += 1
                continue
            key = _version_key(feature)
            if key in seen:
                continue
            seen.add(key)
            rows.append(_to_row(feature, result.source_url, ingested_at))
            unknown |= set(feature.get("properties") or {}) - KNOWN_PROPERTIES

    if skipped:
        log.warning("Skipped %d deleted events without an id", skipped)
    if unknown:
        # The fields are still preserved in feature_json; the typed columns just don't have them.
        log.warning("Unknown properties (kept only in feature_json): %s", sorted(unknown))
    if not rows:
        log.info("Received %d events, no new versions to write", received)
        return WriteResult(received=received, written=0, path=None, skipped_without_id=skipped)

    table = pa.Table.from_pylist(rows, schema=RAW_SCHEMA)
    path = (
        raw_dir
        / f"ingestion_date={ingested_at:%Y-%m-%d}"
        / f"run_{ingested_at:%Y%m%dT%H%M%S%fZ}.parquet"
    )
    _write_atomically(table, path)
    log.info("Received %d events, wrote %d new versions to %s", received, len(rows), path)
    return WriteResult(received=received, written=len(rows), path=path, skipped_without_id=skipped)


def existing_versions(raw_dir: Path) -> set[tuple[str, int | None]]:
    """The (id, updated) keys of every event version already in the raw layer."""
    files = sorted(raw_dir.glob("ingestion_date=*/*.parquet"))
    if not files:
        return set()
    table = ds.dataset([str(f) for f in files], format="parquet").to_table(
        columns=["id", "updated"]
    )
    return set(zip(table["id"].to_pylist(), table["updated"].to_pylist(), strict=True))


def _is_deleted_without_id(feature: dict[str, Any]) -> bool:
    # Observed in live data (Dec 2026): part of the deleted events (1% to 22% depending on the
    # window) come back with id "" and no net/code/ids. A deletion with no identity cannot be
    # applied to any event, so it is dropped.
    # A non-deleted event without id is still a contract violation (see _version_key).
    status = (feature.get("properties") or {}).get("status")
    return not feature.get("id") and status == "deleted"


def _version_key(feature: dict[str, Any]) -> tuple[str, int | None]:
    event_id = feature.get("id")
    if not event_id:
        raise SchemaError(f"feature without id: {json.dumps(feature)[:200]}")
    return event_id, (feature.get("properties") or {}).get("updated")


def _to_row(feature: dict[str, Any], source_url: str, ingested_at: datetime) -> dict[str, Any]:
    properties = feature.get("properties") or {}
    row: dict[str, Any] = {"id": feature["id"]}
    for name, _ in PROPERTY_FIELDS:
        value = properties.get(name)
        row[name] = _strict_int(feature["id"], name, value) if name in INTEGER_PROPERTIES else value

    coordinates = list((feature.get("geometry") or {}).get("coordinates") or [])
    longitude, latitude, depth = (coordinates + [None, None, None])[:3]
    row.update(
        longitude=longitude,
        latitude=latitude,
        depth=depth,
        feature_json=json.dumps(feature, ensure_ascii=False, separators=(",", ":")),
        source_url=source_url,
        ingested_at=ingested_at,
    )
    return row


def _strict_int(event_id: str, name: str, value: Any) -> int | None:
    # pyarrow silently truncates 3.5 to 3 when building an int64 column, so check first.
    if value is None:
        return None
    if isinstance(value, bool):
        raise SchemaError(f"{event_id}: {name}={value!r} is not an integer")
    if isinstance(value, int):
        return value
    if isinstance(value, float) and value.is_integer():
        return int(value)
    raise SchemaError(f"{event_id}: {name}={value!r} is not an integer")


def _write_atomically(table: pa.Table, path: Path) -> None:
    if path.exists():
        raise FileExistsError(f"{path} already exists; raw files are never overwritten")
    path.parent.mkdir(parents=True, exist_ok=True)
    # Hidden name with a non-.parquet suffix: readers globbing *.parquet ignore it.
    tmp = path.with_name(f".{path.name}.tmp")
    try:
        pq.write_table(table, tmp, compression="zstd")
        os.replace(tmp, path)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise
