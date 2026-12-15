# 0006. Staging: one row per event, flags instead of filters

- Status: Accepted
- Date: 2026-12-14

## Context

The raw layer holds every version of every event. Three things in live USGS data mean that "the
latest version of each id" is not the same as "the earthquakes that exist":

- **Deletions.** USGS deletes events; the latest version has `status = 'deleted'`.
- **Association stubs.** When two networks' detections are merged into one event, the secondary id
  can remain as a stub with null `status`, `time` and `mag` (146 in three months).
- **Retired ids.** When USGS changes an event's preferred id (for example `aka2026xsdzxo` became
  `us6000uerp`), the old id disappears from the API with no deletion and no new version. Looking
  it up returns the new event. The only trace is the new event listing the old id in `ids`. One
  incremental run produced 46 earthquakes counted twice before this was handled.

## Decision

`stg_earthquakes` is a view with one row per event id (latest by `updated`, then `ingested_at`),
renamed and typed, plus:

- `is_deleted`, `is_association_stub` and `superseded_by_event_id` (set when a newer live event
  lists this id in its `ids`).
- `is_current`: none of the above. Marts count earthquakes with `where is_current`.
- `last_changed_at_utc`: the latest ingestion that affects the row, either its own version or the
  event that superseded it (see ADR 0007).
- Timestamps as naive `TIMESTAMP` in UTC with a `_utc` suffix.

The raw Parquet is registered as the view `usgs.raw_events` by an `on-run-start` macro and
declared as a normal dbt source.

## Alternatives considered

- **Filter deletions, stubs and retired ids in staging.** Downstream incremental models would never
  receive the change and would keep the old live row (ADR 0007).
- **`TIMESTAMPTZ` columns.** Casting to a date uses the session time zone, so the same query can put
  an event on different days on different machines. Unit tests caught this: fixtures without an
  offset were read in the machine's local time zone.
- **`external_location` on the source (dbt-duckdb).** Works for queries, but dbt unit tests need
  the source to exist as a relation to read its column types. The alternatives were SQL fixtures
  listing all 33 columns, or an extra base model only for testability.
- **Staging as a table.** Rebuilding the view costs milliseconds at about 130,000 versions a year.

## Consequences

- One warning-level test remains: two distinct earthquakes 19 s apart both list the same `us`
  detection. It is a real catalog pattern, not a double count, so the test warns and does not fail.
- The superseded rule trusts the `ids` field and `updated` ordering; a pattern it does not cover
  will show up in that warning.
- The raw view stores the Parquet path as configured. With a relative `USGS_DATA_DIR`, dbt must run
  from `dbt/`.
