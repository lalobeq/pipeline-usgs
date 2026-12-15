# 0002. Incremental extraction: backfill by origin time, increments by `updatedafter`

- Status: Accepted
- Date: 2026-12-11

## Context

The FDSN Event API (version 2.9.0) was checked against its documentation and the live service:

- `updatedafter` returns events updated after an instant. There is no `updatedbefore`, and no
  way to get past versions of an event: the API is a current-state snapshot, not a change log.
- `starttime` defaults to "now - 30 days" **even when `updatedafter` is set**. In a live sample,
  22% of recent revisions were for events older than 30 days and would have been silently lost.
- A query matching more than 20,000 events fails with HTTP 400.
- Time parameters have one-second precision (fractions are ignored) and inclusive bounds. This is
  not in the documentation; it was measured.
- Offset paging exists, but deep offsets are slow (27 s for `offset=100001`).
- Every event is published after it happens, so `updated >= time` always (0 exceptions in
  14,783 live events).

## Decision

Two modes that share one write path:

- **`backfill --start --end`** loads every event with *origin time* in the range. It is a
  snapshot of the past as it looks today.
- **`incremental`** loads every event *updated* after `watermark - lookback`, for every origin
  time from `origin_start` (the start of the loaded scope) to the run start. It captures new
  events and revisions of old ones, and always sends an explicit `starttime`.

State lives in `data/state/usgs_events.json` (`watermark`, `origin_start`):

- **Watermark value.** The incremental watermark is the instant the run *started*, not the
  largest `updated` seen. A run makes several requests, and an event can change between them.
  Everything updated before the run started is guaranteed to be in some response.
- **First backfill.** Creates the watermark at `min(run start, end)`. Events with origin up to
  `end` are captured as of the run start. An event with origin after `end` has `updated > end`,
  so the next incremental run picks it up.
- **Later backfills.** Never move the watermark. They may widen `origin_start`, but only if the
  new range reaches the loaded scope (otherwise the run fails with `ScopeGapError`).
- **Lookback.** Incremental runs subtract a lookback (default 60 min) to cover clock skew, the
  API's 60 s CDN cache and indexing lag. The overlap is free because raw writes are idempotent
  (ADR 0003).

To stay under the 20,000 limit, the origin-time range is split in halves, using the `count`
method, until each window matches at most 15,000 events (headroom because `count` and `query`
are separate requests). Each window is then fetched with a single request.

## Alternatives considered

- **Watermark = max(`updated`) seen.** Misses an event updated between two requests of the
  same run, after its window was already fetched.
- **First watermark = backfill run start.** This was the first implementation. Running it
  against the live API showed a gap: events with origin between the backfill `end` and the run
  start, not updated since, were never fetched (~300 events for a one-day gap).
- **Airflow-provided data intervals instead of stored state.** Replaying an interval by update
  time is impossible without `updatedbefore` or past versions, and stored state keeps the CLI
  usable without Airflow. To be revisited in phase 3.
- **Offset paging instead of window splitting.** If an event's origin time is revised during
  paging, every later event shifts one position and one can be skipped silently. Deep offsets
  are also slow. One request per window is a consistent snapshot.
- **Rely on `updatedafter` alone.** Loses revisions of events older than 30 days (see Context).

## Consequences

- Revisions are tracked for every event since `origin_start`, so the incremental range grows
  over time. Window splitting keeps each request under the limit.
- The history of revisions starts when ingestion starts. A backfill cannot recover versions that
  existed before it ran.
- Adjacent windows share their boundary second, so an event can appear twice in one run. The
  writer deduplicates.
- Runs must not overlap. Phase 3 will set `max_active_runs=1` in Airflow.
- The API documents time-range limits that are "not enforced yet" (for example 731 days
  worldwide without `limit`). If they are enforced, window splitting will also need a maximum
  window length.
