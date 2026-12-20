# 0011. Dashboard on the last npm release of Evidence, reading the marts only

- Status: Accepted
- Date: 2026-12-19

## Context

The spec asks for an Evidence dashboard (SQL and Markdown over DuckDB), with Streamlit only as
a fallback if Evidence is a blocker. In December 2026 Evidence is two different products:

- **The npm framework** (`@evidence-dev/evidence`, MIT) that the spec describes: pages in
  Markdown with SQL blocks, a local DuckDB connector, and a static site as output. Its last
  release is 40.1.8, from February 2026. The official template now marks `npm run dev` and
  `npm run sources` as deprecated and points to a new CLI.
- **The new Evidence** (Evidence Studio and its CLI): a different syntax (Markdoc components,
  ClickHouse SQL), tied to an Evidence Studio account or to a `connection.yaml`. Its connectors
  are for remote warehouses only (Snowflake, BigQuery, Postgres, MotherDuck, Athena...). The CLI
  source has no connector for a local DuckDB file.

Tested against this project's warehouse:

- The npm framework's DuckDB driver is DuckDB 1.4.2. It opens the warehouse written by DuckDB
  1.5.6: by default DuckDB still writes a storage format that older versions read
  (`storage_compatibility_version` is `v0.10.2`; the file reports `v1.0.0+`).
- `npm install` fails on a fresh resolve: TypeScript 7 does not satisfy the framework's peer
  range. Holding TypeScript at 5.9 fixes it.
- `npm run sources` and `npm run build:strict` work on Node 22.

## Decision

- **Evidence 40.1.8** in `dashboard/`, pinned with exact versions in `package.json` (Evidence,
  core components, DuckDB connector), an `overrides` entry for TypeScript 5.9.3, and
  `package-lock.json`.
- **The dashboard reads only the marts** (`fct_earthquakes`, `mart_daily_activity`,
  `mx_earthquakes`), through four queries in `dashboard/sources/usgs/`. A dbt exposure lists
  them, so `dbt ls --select +exposure:earthquake_dashboard` shows what the dashboard needs.
- It opens `data/warehouse.duckdb` read-only. `npm run sources` copies the query results to
  Parquet, and the pages query those copies in the browser (DuckDB-WASM).
- Two pages: worldwide activity and Mexico. A date range filters every query on a page.
- Evidence's anonymous usage statistics are off (`evidence.settings.json`), as with dbt. The
  `SEND_ANONYMOUS_USAGE_STATS` environment variable does not work in this version: the code
  checks it only when no settings object exists, and one always does.
- **Local for now**: `npm run dev` or `npm run build && npm run preview`. Publishing the static
  build (for example to GitHub Pages) is a later decision.

## Alternatives considered

- **The new Evidence with MotherDuck or Postgres.** Moves the marts to a hosted service or adds
  a database to keep in sync, plus an account and a token, only to draw charts. Worth another
  look with Athena (phase 5), which the new Evidence supports directly.
- **Streamlit.** Python, reads DuckDB directly, actively maintained. It needs a running
  server, so it cannot be published as a static site, and the spec reserves it for when
  Evidence blocks. Evidence does not block.
- **Evidence over staging or over raw Parquet.** Staging is a view over the raw layer, and the
  warehouse that Airflow builds registers the raw view with the container's path
  (`/opt/pipeline/data`). From the host, staging fails to resolve until a host `dbt build`
  registers the view again. Marts are tables and read the same from anywhere. They are also
  the contract: models upstream can change without breaking the dashboard.

## Consequences

- The framework gets no more fixes. The lockfile freezes a working set; when it breaks, the
  dashboard is one folder that nothing else depends on, and moving it to Streamlit or the new
  Evidence does not touch the pipeline.
- `node_modules` is about 740 MB. The build is about 160 MB: two DuckDB-WASM binaries (about
  74 MB) and the page query results that the build runs ahead of time (about 67 MB). The
  dashboard is excluded from the Docker build context.
- Renaming or dropping a mart column that a source query uses breaks the dashboard. The CI
  does not build it yet; the exposure documents the dependency, and `npm run sources &&
  npm run build:strict` checks it.
- `npm run sources` fails while another process holds the warehouse open for writing (for
  example dbt inside Airflow at 00:00 UTC). Run it again.
