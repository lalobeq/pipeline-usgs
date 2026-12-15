# usgs-quake-pipeline

Daily pipeline that ingests earthquake events from the USGS FDSN Event API, lands them as
append-only Parquet, transforms them with dbt on DuckDB, and publishes an Evidence dashboard.

```text
USGS FDSN Event API ──► ingest (Python) ──► raw Parquet ──► DuckDB + dbt ──► Evidence
                         backfill /          partitioned     staging → marts   dashboard
                         incremental         by ingestion
                                             date
```

USGS revises events after publishing them (magnitude, location, status), and deletes some. The
core of this project is loading those late updates incrementally and idempotently.

## Status

| Phase | Scope | State |
| --- | --- | --- |
| 1 | Ingestion: API client, watermark, idempotent Parquet raw layer, CLI | Done |
| 2 | dbt on DuckDB: staging, marts, tests | Next |
| 3 | Airflow orchestration, backfill | Planned |
| 4 | Evidence dashboard, CI, docs | Planned |

## Quick start

Requires [uv](https://docs.astral.sh/uv/).

```sh
uv sync
uv run usgs-ingest backfill --start 2026-09-01 --end 2026-12-11   # load history, create watermark
uv run usgs-ingest incremental                                    # new events + revisions since then
```

Run `incremental` as often as you like: a run that finds nothing new writes nothing.

Options: `--data-dir` (default `data`), `incremental --lookback-minutes N` (default 60), and
`incremental --updated-after ISO_DATETIME` to override the stored watermark.

## Data layout

```text
data/
├── raw/usgs_events/ingestion_date=YYYY-MM-DD/run_<timestamp>.parquet   # append-only
└── state/usgs_events.json                                              # watermark, origin_start
```

Each raw row is one version of an event, keyed by `(id, updated)`, with the API's own field
names and types, the full original feature in `feature_json`, and `ingested_at` / `source_url`.

## How ingestion works

- **backfill** loads events by origin time: a snapshot of the past as it looks today.
- **incremental** loads events updated since the watermark (minus a lookback) for every origin
  time in scope, so it catches revisions of old events, not only new ones.
- Ranges over 15,000 events are split into origin-time windows, one request each, to stay under
  the API's 20,000-result limit without offset paging.
- Versions already in raw are skipped; files are written atomically; state is saved after data.

Details and trade-offs are in the decision records:

- [0001 Raw layer layout](docs/decisions/0001-raw-layer-layout.md)
- [0002 Incremental extraction](docs/decisions/0002-incremental-extraction.md)
- [0003 Idempotent raw writes](docs/decisions/0003-idempotent-raw-writes.md)
- [0004 Ingestion dependencies](docs/decisions/0004-ingestion-dependencies.md)

## USGS API behaviour worth knowing

Checked against the live service (API 2.9.0) in December 2026:

| Behaviour | Consequence |
| --- | --- |
| `starttime` defaults to now − 30 days even with `updatedafter` | Always send `starttime` |
| No `updatedbefore`, no past versions of an event | Revision history starts when ingestion starts |
| More than 20,000 matches → HTTP 400 | Split by origin-time windows |
| Time parameters ignore fractional seconds; bounds are inclusive | Windows overlap by one second; dedup |
| Deleted events only with `includedeleted=true` | Always requested, so deletions reach the warehouse |
| Empty GeoJSON result is HTTP 200, not the documented 204 | Both handled |
| Some deleted events have `id: ""` and no `net`/`code`/`ids` | Dropped with a warning |
| Some events have `status`, `time` and `mag` all null | Kept in raw; handled in staging |
| `updated >= time` for every event | Lets the first watermark start at the backfill end |

## Development

```sh
uv run ruff check . && uv run ruff format --check .
uv run pytest
```

Tests never call the network: they use an in-memory fake of the API that reproduces the
behaviour above.
