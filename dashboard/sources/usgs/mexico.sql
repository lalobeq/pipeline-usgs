-- Current earthquakes in Mexico, by normalized region (see the mx_earthquakes model).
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
    status,
    felt_reports,
    pager_alert,
    event_url
from mx_earthquakes
