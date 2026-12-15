-- The grain of mart_daily_activity is one row per UTC day and region.

select
    activity_date,
    region,
    count(*) as rows_for_day_and_region
from {{ ref('mart_daily_activity') }}
group by activity_date, region
having count(*) > 1
