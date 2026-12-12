# usgs-quake-pipeline

Daily pipeline that ingests earthquake events from the USGS FDSN Event API, lands them as
append-only Parquet, transforms them with dbt on DuckDB, and publishes an Evidence dashboard.

> Work in progress. Phase 1 (ingestion) is under construction.
