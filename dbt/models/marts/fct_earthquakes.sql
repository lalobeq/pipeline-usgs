{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='event_id',
        on_schema_change='fail',
        merge_update_condition='DBT_INTERNAL_SOURCE.updated_at_utc >= DBT_INTERNAL_DEST.updated_at_utc'
    )
}}

-- One row per event, kept current by merging recently ingested versions into the table.
--
-- Deleted events and association stubs stay here, flagged. An incremental model only touches
-- the rows it receives: filtering deletions out here would leave the previous, live version of
-- a deleted event in the table forever. Models that read this table filter instead.
--
-- merge_update_condition: a version only overwrites an older or equal one, so a stale version
-- arriving late (for example from a backfill) cannot replace a newer one. With >= instead of >,
-- re-running rewrites identical values and the result stays the same.

with events as (

    select * from {{ ref('stg_earthquakes') }}

    {% if is_incremental() %}
    -- Re-merge everything that reached the raw layer since a few days before the newest row
    -- already here. The merge is idempotent, so the overlap is free and covers reruns.
    where ingested_at_utc >= (
        select coalesce(max(ingested_at_utc), timestamp '1900-01-01')
            - interval '{{ var("fct_lookback_days") }} days'
        from {{ this }}
    )
    {% endif %}

),

region_aliases as (

    select * from {{ ref('region_aliases') }}

),

events_with_region as (

    select
        events.*,
        case
            -- "Georgia" is both a US state and a country (seen in live data); only the
            -- coordinates tell them apart.
            when events.region_raw = 'Georgia' and events.longitude > 0 then 'Georgia (country)'
            else coalesce(region_aliases.region, events.region_raw)
        end as region
    from events
    left join region_aliases
        on events.region_raw = region_aliases.alias

)

select
    event_id,
    origin_time_utc,
    updated_at_utc,
    ingested_at_utc,
    status,
    is_deleted,
    is_association_stub,
    event_type,
    magnitude,
    mag_type,
    longitude,
    latitude,
    depth_km,
    place,
    region,
    network,
    associated_ids,
    significance,
    has_tsunami_flag,
    felt_reports,
    max_reported_intensity,
    max_estimated_intensity,
    pager_alert,
    title,
    event_url
from events_with_region
