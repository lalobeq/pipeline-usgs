{{ config(severity='warn') }}

-- Two current events should never list the same associated id: that would mean one physical
-- earthquake is counted twice. Superseded ids and association stubs are already excluded by
-- is_current; anything left here is a pattern the staging rules do not cover yet, so it warns
-- instead of failing the build.

with current_events as (

    select event_id, associated_ids
    from {{ ref('stg_earthquakes') }}
    where is_current
        and associated_ids is not null

),

exploded as (

    select
        event_id,
        unnest(string_split(trim(associated_ids, ','), ',')) as associated_id
    from current_events

)

select
    associated_id,
    list(distinct event_id order by event_id) as event_ids
from exploded
group by associated_id
having count(distinct event_id) > 1
