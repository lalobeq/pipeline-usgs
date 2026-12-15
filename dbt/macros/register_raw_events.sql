{#
    Registers the append-only raw Parquet layer as the view usgs.raw_events, so dbt sees the
    source as a real relation: unit tests can read its column types and the source shows up in
    docs. A view copies nothing; DuckDB re-reads the glob every time the view is queried, so
    files written by new ingestion runs appear without re-running this macro.

    The path is resolved by DuckDB relative to the working directory: run dbt from dbt/, or set
    USGS_DATA_DIR to an absolute path.
#}
{% macro register_raw_events() %}
    {% set raw_glob = env_var('USGS_DATA_DIR', '../data') ~ '/raw/usgs_events/*/*.parquet' %}
    create schema if not exists usgs;
    create or replace view usgs.raw_events as
    select * from read_parquet('{{ raw_glob }}', hive_partitioning = true);
{% endmacro %}
