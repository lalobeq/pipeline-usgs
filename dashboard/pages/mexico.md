---
title: Mexico
---

```sql status
select
    strftime(first_origin_time_utc, '%Y-%m-%d') as first_day,
    strftime(last_origin_time_utc, '%Y-%m-%d') as last_day
from usgs.pipeline_status
```

Earthquakes located in Mexico from <Value data={status} column=first_day/> to
<Value data={status} column=last_day/>, UTC.

```sql days
select distinct activity_date from usgs.daily_activity order by activity_date
```

<DateRange name=period data={days} dates=activity_date title="Origin date" />

```sql mx_in_period
select *
from usgs.mexico
where origin_date between '${inputs.period.start}' and '${inputs.period.end}'
```

```sql totals
select
    count(*) as earthquakes,
    count(*) filter (where magnitude >= 4.5) as m45_plus,
    max(magnitude) as max_magnitude,
    sum(coalesce(felt_reports, 0)) as felt_reports
from ${mx_in_period}
```

<BigValue data={totals} value=earthquakes fmt=num0 title="Earthquakes recorded" />
<BigValue data={totals} value=m45_plus fmt=num0 title="M4.5 and above" />
<BigValue data={totals} value=max_magnitude title="Largest magnitude" fmt="0.0" />
<BigValue data={totals} value=felt_reports fmt=num0 title="'Did you feel it?' reports" />

```sql weekly
select
    date_trunc('week', origin_date) as week,
    count(*) as earthquakes
from ${mx_in_period}
group by week
order by week
```

<BarChart
    data={weekly}
    x=week
    y=earthquakes
    title="Earthquakes per week"
    subtitle="Weeks start on Monday; the first and last weeks can be partial"
/>

```sql map_points
select
    latitude,
    longitude,
    magnitude,
    place,
    depth_km,
    strftime(origin_time_utc, '%Y-%m-%d %H:%M') as origin_utc,
    event_url
from ${mx_in_period}
```

<BubbleMap
    data={map_points}
    lat=latitude
    long=longitude
    size=magnitude
    value=magnitude
    valueFmt="0.0"
    sizeFmt="0.0"
    pointName=place
    link=event_url
    maxSize=14
    startingLat=23
    startingLong=-102
    startingZoom=4
    height=460
    title="All earthquakes in Mexico"
    tooltip={[
        {id: 'place', showColumnName: false, valueClass: 'font-semibold'},
        {id: 'magnitude', fmt: '0.0'},
        {id: 'depth_km', title: 'Depth (km)', fmt: '0'},
        {id: 'origin_utc', title: 'Origin (UTC)'}
    ]}
/>

```sql largest
select
    strftime(origin_time_utc, '%Y-%m-%d %H:%M') as origin_utc,
    magnitude,
    mag_type,
    place,
    depth_km,
    felt_reports,
    event_url
from ${mx_in_period}
order by magnitude desc nulls last
limit 15
```

<DataTable data={largest} rows=15 title="Largest earthquakes">
    <Column id=origin_utc title="Origin (UTC)" />
    <Column id=magnitude fmt="0.0" />
    <Column id=mag_type title="Type" />
    <Column id=place />
    <Column id=depth_km title="Depth (km)" fmt="0" />
    <Column id=felt_reports title="Felt reports" />
    <Column id=event_url title="USGS" contentType=link linkLabel="Event page" openInNewTab=true />
</DataTable>

## How Mexico is defined

An earthquake counts as Mexican when the place USGS gives it names Mexico. USGS labels events
recorded by the Southern California network as "MX" and the rest as "Mexico"; the pipeline
joins both and leaves out "New Mexico", which a plain text search would include.
Offshore earthquakes labeled with a neighboring country, for example near the Guatemala border,
are not included.
