# 0007. fct_earthquakes: incremental merge with a lookback and an update guard

- Status: Accepted
- Date: 2026-12-14

## Context

`fct_earthquakes` holds one row per event and must follow revisions, deletions and retired ids
over time without being rebuilt from the whole raw layer every day. An incremental model only
updates the rows its query returns.

## Decision

- `materialized='incremental'`, `incremental_strategy='merge'`, `unique_key='event_id'`
  (DuckDB's native `MERGE`, ADR 0005).
- Each run selects staging rows with
  `last_changed_at_utc >= max(last_changed_at_utc in fct) - 3 days` (`var('fct_lookback_days')`).
  The column is `last_changed_at_utc`, not `ingested_at_utc`: a retired id never gets a version of
  its own, only the event that replaced it does.
- Deleted, stub and superseded events stay in the table with their flags (`is_current = false`).
- `merge_update_condition: DBT_INTERNAL_SOURCE.updated_at_utc >= DBT_INTERNAL_DEST.updated_at_utc`.
- `on_schema_change='fail'`: a schema change requires an explicit `--full-refresh`.
- `mart_daily_activity` is a table rebuilt in full; `dim_region` too; the Mexico view is a view.

## Alternatives considered

- **Filter on `ingested_at_utc`.** Misses retired ids: their own row never changes.
- **Filter out non-current events before the merge.** The table would keep the previous live row
  of a deleted or retired event forever.
- **Delete rows in the merge (`merge_clauses` with `delete`).** Works, but loses the record of what
  USGS deleted or merged.
- **`>` in the update guard.** Re-runs would skip identical rows, and a retired id (same version,
  new flags) would never be updated.
- **No lookback (`>` the max).** Correct only if every run succeeds once; the overlap makes reruns
  and partial failures safe because the merge is idempotent.
- **Incremental `mart_daily_activity`.** A revision changes aggregates of past days; tracking which
  days to recompute costs more than rebuilding the whole table in under a second.

## Consequences

- While the raw layer is append-only, staging always selects the newest version, so the update
  guard never triggers. It is defense in depth: an end-to-end test removes a raw file and shows the
  table does not go back to an older version (and fails without the guard).
- `dbt build --full-refresh` rebuilds the table from the raw layer, the system of record.
