-- Current earthquakes, one row per event: no deleted events, association stubs or ids that
-- USGS retired. Quarry blasts, explosions and other non-earthquake events are left out.
select
    event_id,
    origin_time_utc,
    cast(origin_time_utc as date) as origin_date,
    magnitude,
    mag_type,
    depth_km,
    latitude,
    longitude,
    place,
    coalesce(region, 'Unknown') as region,
    status,
    significance,
    has_tsunami_flag,
    felt_reports,
    pager_alert,
    event_url
from fct_earthquakes
where is_current
    and event_type = 'earthquake'
