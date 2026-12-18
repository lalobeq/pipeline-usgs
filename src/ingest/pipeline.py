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
    """The raw layer has data but the ingestion state is gone: a broken installation."""


class NotInitializedError(RuntimeError):
    """Nothing has been ingested yet: an incremental run needs a backfill first."""


class ScopeGapError(ValueError):
    """A backfill would leave origin times between it and the loaded data uncovered."""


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

    On first use, creates the watermark at min(run start, end). Events with origin up to `end`
    are captured as of the run start; an event with origin after `end` was necessarily updated
    after `end` (it cannot be published before it happens), so incremental runs pick it up.

    Later backfills only widen `origin_start`, and must reach the current scope so they leave no
    gap. They never move the watermark: events outside the backfilled range may have updates
    after it that no run has fetched yet.
    """
    run_started_at = run_started_at or datetime.now(UTC)
    state = load_state(data_dir / STATE_FILE)
    if state is not None and end < state.origin_start:
        raise ScopeGapError(
            f"Backfill ends at {end} but loaded data starts at {state.origin_start}; "
            "extend --end to reach it so no gap is left."
        )

    results = fetch_events(client, start=start, end=end)
    write = write_raw(results, data_dir / RAW_SUBDIR, ingested_at=run_started_at)

    if state is None:
        new_state = IngestionState(watermark=min(run_started_at, end), origin_start=start)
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

    Without state, raises NotInitializedError if the raw layer is empty (a new installation:
    nothing to do until a backfill runs) and MissingStateError if it has data (the state was
    lost, which must not pass silently).
    """
    state = load_state(data_dir / STATE_FILE)
    if state is None:
        if any((data_dir / RAW_SUBDIR).glob("ingestion_date=*/*.parquet")):
            raise MissingStateError(
                f"The raw layer has data but {data_dir / STATE_FILE} is missing. Restore the "
                "state file, or run `usgs-ingest backfill` over the loaded range to recreate it."
            )
        raise NotInitializedError(
            f"Nothing ingested yet in {data_dir}. "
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
