-- One row per event: the latest version of each id, renamed and typed, with flags that say
-- whether the event is still a current, live earthquake record.
--
-- Timestamps are naive TIMESTAMPs in UTC (suffix _utc). A TIMESTAMPTZ would be converted to a
-- date using the session's time zone, so the same query could bucket an event into different
-- days on different machines.

with source as (

    select * from {{ source('usgs', 'raw_events') }}

),

latest_version as (

    select *
    from source
    qualify row_number() over (
        partition by id
        order by updated desc, ingested_at desc
    ) = 1

),

-- Every id listed in the `ids` field of a live event, paired with the event that lists it.
associations as (

    select
        id as listing_event_id,
        updated as listing_updated,
        ingested_at as listing_ingested_at,
        unnest(string_split(trim(ids, ','), ',')) as associated_id
    from latest_version
    where status in ('automatic', 'reviewed')
        and ids is not null

),

-- When USGS merges detections from two networks into one event, it keeps one preferred id.
-- The other id disappears from the API with no deletion and no new version (verified against
-- the live service), so the only trace is the newer event listing it in `ids`.
superseded as (

    select
        latest_version.id,
        arg_max(associations.listing_event_id, associations.listing_updated)
            as superseded_by_event_id,
        max(associations.listing_ingested_at) as superseded_by_ingested_at
    from latest_version
    inner join associations
        on associations.associated_id = latest_version.id
        and associations.listing_event_id <> latest_version.id
        and associations.listing_updated > latest_version.updated
    group by latest_version.id

),

flagged as (

    select
        latest_version.*,
        coalesce(latest_version.status = 'deleted', false) as is_deleted,
        -- The secondary id of an association can also remain as a stub with null status,
        -- time and magnitude (only visible with includedeleted=true).
        latest_version.status is null as is_association_stub,
        superseded.superseded_by_event_id,
        superseded.superseded_by_ingested_at
    from latest_version
    left join superseded
        on latest_version.id = superseded.id

)

select
    id as event_id,
    epoch_ms(time) as origin_time_utc,
    epoch_ms(updated) as updated_at_utc,
    timezone('UTC', ingested_at) as ingested_at_utc,
    -- Last time anything that affects this row reached the raw layer: its own latest version,
    -- or the newer event that superseded it. Incremental models filter on this, because a
    -- superseded event never gets a new version of its own.
    timezone('UTC', greatest(ingested_at, coalesce(superseded_by_ingested_at, ingested_at)))
        as last_changed_at_utc,

    status,
    is_deleted,
    is_association_stub,
    superseded_by_event_id,
    not is_deleted
        and not is_association_stub
        and superseded_by_event_id is null as is_current,
    type as event_type,

    mag as magnitude,
    magType as mag_type,
    longitude,
    latitude,
    depth as depth_km,

    place,
    -- Text after the last comma ("7 km NW of The Geysers, CA" -> "CA"), or the whole place
    -- when it has no comma ("Mid-Indian Ridge").
    nullif(trim(string_split(place, ',')[-1]), '') as region_raw,

    net as network,
    code as network_code,
    ids as associated_ids,
    sources as contributing_networks,
    types as product_types,

    sig as significance,
    coalesce(tsunami = 1, false) as has_tsunami_flag,
    felt as felt_reports,
    cdi as max_reported_intensity,
    mmi as max_estimated_intensity,
    alert as pager_alert,
    nst as station_count,
    dmin as nearest_station_deg,
    rms as rms_residual_s,
    gap as azimuthal_gap_deg,

    title,
    url as event_url,
    source_url

from flagged
