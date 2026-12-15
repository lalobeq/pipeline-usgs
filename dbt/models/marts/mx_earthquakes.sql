{{ config(materialized='view') }}

-- Earthquakes in Mexico, by the normalized region: it joins the "MX" (ci network, Baja
-- California) and "Mexico" (us network) labels and leaves out "New Mexico", which a text
-- filter such as place like '%Mexico%' would include (four times as many events).
--
-- Known gap: offshore events labeled with a neighboring country (for example near the
-- Guatemala border) are not included. A point-in-polygon filter would catch them; see ADR 0008.

select
    event_id,
    origin_time_utc,
    magnitude,
    mag_type,
    depth_km,
    latitude,
    longitude,
    place,
    status,
    significance,
    has_tsunami_flag,
    felt_reports,
    max_reported_intensity,
    pager_alert,
    event_url
from {{ ref('fct_earthquakes') }}
where region = 'Mexico'
    and event_type = 'earthquake'
    and is_current
