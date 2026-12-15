# 0001. Raw layer: Parquet partitioned by ingestion date, typed columns plus original JSON

- Status: Accepted
- Date: 2026-12-11

## Context

The raw layer is the pipeline's system of record. Downstream models (dbt) must be rebuildable
from it at any time. Two properties of the USGS API shape what "complete" means here:

- Events are revised after publication (magnitude, location, status), so the same event arrives
  many times over its life.
- The API only serves the **current** version of an event. A version we did not store cannot be
  fetched again.

## Decision

- **Format:** Parquet files, one new file per run, never modified or overwritten.
- **Partitioning:** Hive-style by ingestion date (UTC):
  `data/raw/usgs_events/ingestion_date=YYYY-MM-DD/run_<timestamp>.parquet`.
- **Columns:**
  - The feature `id` and every documented property, with the API's names and JSON types
    (`magType` stays camelCase; `time` and `updated` stay as epoch milliseconds).
  - `geometry.coordinates` split into `longitude`, `latitude` and `depth`.
  - `feature_json`: the full original feature, so the layer is lossless.
  - Ingestion metadata: `ingested_at` (run start, UTC) and `source_url` (the request URL).
- **Scope:** all event types (including explosions, quarry blasts) and all magnitudes, plus
  deleted events. Filtering happens in dbt, where it is reversible.
- **Validation:** integer properties are validated before building the Arrow table, because
  pyarrow silently truncates `3.5` to `3` in an `int64` column. A violation fails the run.
  Unknown properties produce a warning and stay in `feature_json`.

## Alternatives considered

- **Partition by event date.** A revision of a September event arrives today. Writing it to the
  September partition means rewriting old files (breaks append-only) or creating many small
  files across old partitions. Ingestion-date partitions take exactly one new file per run and
  make "what arrived on day X" trivial to reprocess.
- **Typed columns only.** Simpler, but a field we did not type, or a field USGS adds later, would
  be lost for every version captured before we noticed, and the API cannot replay them.
- **JSON only (pure schema-on-read).** Lossless and the simplest ingestion, but raw becomes
  opaque: every consumer must parse JSON, and Parquet's column pruning and statistics are lost.
- **Filter event types or magnitudes at ingestion.** Irreversible, and the volume (~350
  events/day worldwide) does not justify it.

## Consequences

- Roughly 2x storage for the JSON copy. At ~6 MB for three months of events this is negligible.
- `time` and `updated` are integers in raw; staging must cast them to timestamps.
- Many small files over time (one per daily run). DuckDB handles thousands of files without
  trouble; compaction can be added if it ever matters.
- Deleted events without an `id` (observed in live data, with no `net`, `code` or `ids` either)
  are dropped with a warning, because a deletion without identity cannot be applied. Any
  non-deleted event without `id` fails the run.
