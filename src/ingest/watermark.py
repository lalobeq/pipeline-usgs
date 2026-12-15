"""Ingestion state: how far extraction has progressed.

Stored as a small JSON file next to the raw data and replaced atomically. Pipelines write it only
after the raw Parquet file is in place: if a run crashes between the two writes, the next run
fetches the same window again and the raw layer's (id, updated) deduplication absorbs the overlap.
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path


@dataclass(frozen=True)
class IngestionState:
    # Every event version updated before this instant (UTC) is in the raw layer.
    watermark: datetime
    # Earliest event origin time covered by the raw layer; incremental runs track revisions of
    # events from here on.
    origin_start: datetime


def load_state(path: Path) -> IngestionState | None:
    if not path.exists():
        return None
    data = json.loads(path.read_text())
    return IngestionState(
        watermark=datetime.fromisoformat(data["watermark"]),
        origin_start=datetime.fromisoformat(data["origin_start"]),
    )


def save_state(path: Path, state: IngestionState) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp")
    data = {
        "watermark": state.watermark.isoformat(),
        "origin_start": state.origin_start.isoformat(),
    }
    tmp.write_text(json.dumps(data, indent=2) + "\n")
    os.replace(tmp, path)
