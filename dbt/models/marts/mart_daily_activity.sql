-- Earthquakes per UTC day and region.
--
-- Rebuilt in full on every run: a revision can change the aggregates of any past day (a
-- magnitude corrected from 4.3 to 4.6 changes that day's maximum), and a full rebuild takes
-- well under a second at this volume.

select
    cast(origin_time_utc as date) as activity_date,
    coalesce(region, 'Unknown') as region,
    count(*) as event_count,
    -- The catalog sees small earthquakes only where seismic networks are dense (Alaska,
    -- California). Elsewhere it is complete from about M4.5, so compare regions with this
    -- column and use event_count to follow a single region over time.
    count(*) filter (where magnitude >= 4.5) as event_count_m45_plus,
    max(magnitude) as max_magnitude,
    round(avg(magnitude), 2) as avg_magnitude
from {{ ref('fct_earthquakes') }}
where event_type = 'earthquake'
    and is_current
group by all
