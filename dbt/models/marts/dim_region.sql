-- One row per region found in fct_earthquakes.
--
-- The region name is the key: a region has no identity other than its name, so a surrogate
-- key would add a column nobody reads. country is filled only where the region_aliases seed
-- knows it (US states and territories, Mexico); oceanic regions such as "Mid-Indian Ridge" have
-- no country.

with regions as (

    select distinct region
    from {{ ref('fct_earthquakes') }}
    where region is not null

),

known_regions as (

    -- The seed has one row per alias, and several aliases share a region (CA, California).
    select distinct region, country, is_us_state
    from {{ ref('region_aliases') }}

)

select
    regions.region,
    known_regions.country,
    coalesce(known_regions.is_us_state, false) as is_us_state
from regions
left join known_regions
    on regions.region = known_regions.region
