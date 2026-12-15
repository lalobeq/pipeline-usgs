-- One row per event: the latest version of each id, renamed and typed.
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

)

select
    id as event_id,
    epoch_ms(time) as origin_time_utc,
    epoch_ms(updated) as updated_at_utc,
    timezone('UTC', ingested_at) as ingested_at_utc,

    status,
    coalesce(status = 'deleted', false) as is_deleted,
    -- When USGS associates detections from two networks into one event, the secondary id
    -- remains as a stub with null status, time and magnitude (only visible with
    -- includedeleted=true). Its data lives in the preferred event.
    status is null as is_association_stub,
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

from latest_version
