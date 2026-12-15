{{ config(severity='warn') }}

-- Two live events should never list the same associated id: that means one physical earthquake
-- is counted twice. Association stubs are excluded (they share ids with their preferred event
-- by design). Seen once in three months of live data, so it warns instead of failing the build.

with live as (

    select event_id, associated_ids
    from {{ ref('stg_earthquakes') }}
    where not is_deleted
      and not is_association_stub
      and associated_ids is not null

),

exploded as (

    select
        event_id,
        unnest(string_split(trim(associated_ids, ','), ',')) as associated_id
    from live

)

select
    associated_id,
    list(distinct event_id order by event_id) as event_ids
from exploded
group by associated_id
having count(distinct event_id) > 1
