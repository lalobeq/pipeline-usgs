# 0005. dbt-core 1.11 with dbt-duckdb, pinned below the newest releases

- Status: Accepted
- Date: 2026-12-14

## Context

The transformation layer runs dbt on DuckDB. When this was decided (December 2026):

- dbt v2 (formerly dbt Fusion) is the default install and has a built-in DuckDB adapter, but
  its bundled driver does not load DuckDB extensions such as `parquet`, its static analysis can
  fail on `read_parquet()`, and some `dbt-duckdb` features are not supported yet.
- `dbt-duckdb` 1.12.0 was published the same day, adding DuckDB 2.0 support. DuckDB 2.0 is a new
  major version (October 2026).
- `dbt-duckdb`'s `merge` incremental strategy uses DuckDB's native `MERGE` and needs DuckDB 1.4+.
- Phase 4 serves the warehouse file to Evidence, which ships its own DuckDB build.

## Decision

- dbt-core 1.11.x, dbt-duckdb 1.11.1 and duckdb 1.5.x (`< 2`), in a uv dependency group `dbt`
  that `uv sync` installs by default. The ingest package does not import dbt, so dbt is not one
  of its runtime dependencies.
- The adapter and dbt-core share a minor version, which is the combination released together.
- Anonymous usage statistics are disabled in `dbt_project.yml`.

## Alternatives considered

- **dbt v2.** Reads this project's raw Parquet with the most friction, and features we rely on are
  still missing. The models are standard dbt SQL, so moving later is cheap.
- **dbt-core 1.12 + dbt-duckdb 1.12 + DuckDB 2.0.** Newest, but the adapter release had no track
  record yet, and a DuckDB 2.0 database file may not open in the DuckDB build Evidence ships.

## Consequences

- `dbt --version` reports that updates are available. Upgrading is a one-line change in
  `pyproject.toml` once the newer releases have settled and Evidence's DuckDB is checked.
