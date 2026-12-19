-- How fresh the warehouse is: the last time a new event version arrived, and the time span
-- of the events it holds.
select
    max(ingested_at_utc) as last_ingested_at_utc,
    min(origin_time_utc) as first_origin_time_utc,
    max(origin_time_utc) as last_origin_time_utc
from fct_earthquakes
