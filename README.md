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
| 2 | dbt on DuckDB: staging, marts, tests | Done |
| 3 | Airflow orchestration, backfill | Next |
| 4 | Evidence dashboard, CI, docs | Planned |

## Quick start

Requires [uv](https://docs.astral.sh/uv/).

```sh
uv sync
uv run usgs-ingest backfill --start 2026-09-01 --end 2026-12-11   # load history, create watermark
uv run usgs-ingest incremental                                    # new events + revisions since then
cd dbt && uv run dbt build                                        # warehouse: staging, marts, tests
uv run dbt source freshness                                       # raw updated in the last 26 h?
```

Run `incremental` as often as you like: a run that finds nothing new writes nothing.

Options: `--data-dir` (default `data`), `incremental --lookback-minutes N` (default 60), and
`incremental --updated-after ISO_DATETIME` to override the stored watermark.

## Data layout

```text
data/
├── raw/usgs_events/ingestion_date=YYYY-MM-DD/run_<timestamp>.parquet   # append-only
├── state/usgs_events.json                                              # watermark, origin_start
└── warehouse.duckdb                                                    # dbt models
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

## How the transformation works

dbt runs from `dbt/` (the raw path is resolved from the working directory); set `USGS_DATA_DIR`
to an absolute path to run it from anywhere else.

| Model | Grain | Materialization | What it does |
| --- | --- | --- | --- |
| `usgs.raw_events` (source) | event version | view over the Parquet files | Registered on every run; copies nothing |
| `stg_earthquakes` | event | view | Latest version per id, typed; flags deleted, stub and superseded ids; `is_current` |
| `fct_earthquakes` | event | incremental `merge` on `event_id` | Re-merges events changed in the last 3 days of ingestion; keeps flags |
| `dim_region` | region | table | Region from the place text, normalized by the `region_aliases` seed |
| `mart_daily_activity` | UTC day × region | table, full rebuild | Counts (all and M4.5+), max and mean magnitude of current earthquakes |
| `mx_earthquakes` | event | view | Current earthquakes with `region = 'Mexico'` (includes `MX`, excludes New Mexico) |

Count earthquakes with `where is_current`: it excludes deleted events, association stubs and ids
that USGS retired when it changed an event's preferred id.

Region counts depend on how dense the seismic networks are: compare regions with
`event_count_m45_plus`, not `event_count`.

Details and trade-offs are in the decision records:

- [0001 Raw layer layout](docs/decisions/0001-raw-layer-layout.md)
- [0002 Incremental extraction](docs/decisions/0002-incremental-extraction.md)
- [0003 Idempotent raw writes](docs/decisions/0003-idempotent-raw-writes.md)
- [0004 Ingestion dependencies](docs/decisions/0004-ingestion-dependencies.md)
- [0005 dbt engine and versions](docs/decisions/0005-dbt-engine-and-versions.md)
- [0006 Staging: one row per event, flags instead of filters](docs/decisions/0006-staging-current-event-rules.md)
- [0007 Incremental merge for fct_earthquakes](docs/decisions/0007-incremental-fct-merge.md)
- [0008 Regions and the Mexico view](docs/decisions/0008-regions-and-mexico.md)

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
| Some events have `status`, `time` and `mag` all null (association stubs) | Flagged in staging, excluded from counts |
| A changed preferred id makes the old id vanish: no deletion, no new version | Staging marks it superseded by the event that lists it in `ids` |
| Places mix `CA` and `Texas`; Mexico is `MX` or `Mexico`; `New Mexico` contains `Mexico` | Regions normalized by a seed; Mexico filtered by region, never by text |
| `Georgia` is both a US state and a country | Disambiguated by longitude |
| `updated >= time` for every event | Lets the first watermark start at the backfill end |

## Development

```sh
uv run ruff check . && uv run ruff format --check .
uv run pytest                 # all tests, including dbt end to end (~10 s)
uv run pytest -m "not dbt"    # Python tests only
```

Tests never call the network: they use an in-memory fake of the API that reproduces the
behaviour above. `tests/test_dbt_models.py` writes raw files with the real ingest writer and
builds the real dbt project, checking that incremental runs apply revisions, deletions and
retired ids. dbt's own data tests and unit tests run with `dbt build`.
