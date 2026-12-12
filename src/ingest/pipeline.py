"""The two extraction modes.

- backfill: events by *origin time* in a range. The API only serves the current version of each
  event, so this is a snapshot of the past as it looks today.
- incremental: events *updated* since the watermark, for every origin time in scope. Captures new
  events and revisions of old ones.

The watermark is the instant the run started, not the largest `updated` seen: a run can make
several requests, and an event can change between them; everything updated before the run
started is guaranteed to be in one of the responses. Incremental runs subtract a lookback from
the watermark to cover clock skew, the API's 60 s CDN cache and indexing lag; the raw layer's
deduplication makes that overlap free.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

from ingest.client import UsgsClient, fetch_events
from ingest.raw_writer import WriteResult, write_raw
from ingest.watermark import IngestionState, load_state, save_state

RAW_SUBDIR = Path("raw") / "usgs_events"
STATE_FILE = Path("state") / "usgs_events.json"
DEFAULT_LOOKBACK = timedelta(minutes=60)

log = logging.getLogger(__name__)


class MissingStateError(RuntimeError):
    """An incremental run needs the state that a backfill creates."""


@dataclass(frozen=True)
class RunSummary:
    write: WriteResult
    state: IngestionState


def run_backfill(
    client: UsgsClient,
    data_dir: Path,
    *,
    start: datetime,
    end: datetime,
    run_started_at: datetime | None = None,
) -> RunSummary:
    """Load every event with origin time in [start, end].

    Creates the watermark when there is none (all updates before this run started are covered
    for the backfilled range) and widens `origin_start`. It never moves an existing watermark:
    events outside this range may still have updates after it that no run has fetched yet.
    """
    run_started_at = run_started_at or datetime.now(UTC)
    state = load_state(data_dir / STATE_FILE)

    results = fetch_events(client, start=start, end=end)
    write = write_raw(results, data_dir / RAW_SUBDIR, ingested_at=run_started_at)

    if state is None:
        new_state = IngestionState(watermark=run_started_at, origin_start=start)
    else:
        new_state = replace(state, origin_start=min(state.origin_start, start))
    save_state(data_dir / STATE_FILE, new_state)
    return RunSummary(write=write, state=new_state)


def run_incremental(
    client: UsgsClient,
    data_dir: Path,
    *,
    lookback: timedelta = DEFAULT_LOOKBACK,
    updated_after: datetime | None = None,
    run_started_at: datetime | None = None,
) -> RunSummary:
    """Load every event version updated since the watermark (minus `lookback`).

    `updated_after` replaces the stored watermark for this run, as-is, for manual recovery.
    """
    state = load_state(data_dir / STATE_FILE)
    if state is None:
        raise MissingStateError(
            f"No ingestion state at {data_dir / STATE_FILE}. "
            "Run `usgs-ingest backfill` first to load history and create the watermark."
        )
    run_started_at = run_started_at or datetime.now(UTC)
    since = updated_after if updated_after is not None else state.watermark - lookback
    log.info("Fetching events updated after %s with origin time from %s", since, state.origin_start)

    results = fetch_events(
        client, start=state.origin_start, end=run_started_at, updated_after=since
    )
    write = write_raw(results, data_dir / RAW_SUBDIR, ingested_at=run_started_at)

    new_state = replace(state, watermark=run_started_at)
    save_state(data_dir / STATE_FILE, new_state)
    return RunSummary(write=write, state=new_state)
