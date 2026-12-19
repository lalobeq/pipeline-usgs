-- Earthquakes per UTC day and region (current events only).
select
    activity_date,
    region,
    event_count,
    event_count_m45_plus,
    max_magnitude,
    avg_magnitude
from mart_daily_activity
