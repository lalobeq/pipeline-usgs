---
title: Earthquakes worldwide
---

```sql status
select
    strftime(last_ingested_at_utc, '%Y-%m-%d %H:%M') as last_ingested,
    strftime(first_origin_time_utc, '%Y-%m-%d') as first_day,
    strftime(last_origin_time_utc, '%Y-%m-%d') as last_day
from usgs.pipeline_status
```

Earthquakes in the [USGS catalog](https://earthquake.usgs.gov/earthquakes/search/) from
<Value data={status} column=first_day/> to <Value data={status} column=last_day/>. The
pipeline last loaded new data at <Value data={status} column=last_ingested/> UTC. All dates
and times are UTC.

```sql days
select distinct activity_date from usgs.daily_activity order by activity_date
```

<DateRange name=period data={days} dates=activity_date title="Origin date" />

```sql earthquakes_in_period
select *
from usgs.earthquakes
where origin_date between '${inputs.period.start}' and '${inputs.period.end}'
```

```sql totals
select
    count(*) as earthquakes,
    count(*) filter (where magnitude >= 4.5) as m45_plus,
    count(*) filter (where magnitude >= 6) as m6_plus,
    max(magnitude) as max_magnitude
from ${earthquakes_in_period}
```

<BigValue data={totals} value=earthquakes fmt=num0 title="Earthquakes recorded" />
<BigValue data={totals} value=m45_plus fmt=num0 title="M4.5 and above" />
<BigValue data={totals} value=m6_plus fmt=num0 title="M6 and above" />
<BigValue data={totals} value=max_magnitude title="Largest magnitude" fmt="0.0" />

## Activity over time

```sql daily
select
    activity_date,
    sum(event_count_m45_plus) as m45_plus,
    sum(event_count) as all_earthquakes
from usgs.daily_activity
where activity_date between '${inputs.period.start}' and '${inputs.period.end}'
group by activity_date
order by activity_date
```

<BarChart
    data={daily}
    x=activity_date
    y=m45_plus
    title="M4.5+ earthquakes per day"
    subtitle="The catalog is close to complete worldwide from M4.5; spikes are aftershock sequences"
/>

<LineChart
    data={daily}
    x=activity_date
    y=all_earthquakes
    title="All recorded earthquakes per day"
    subtitle="Mostly small events in Alaska and California, where seismic networks are dense"
/>

## Where

```sql map_points
select
    latitude,
    longitude,
    magnitude,
    place,
    strftime(origin_time_utc, '%Y-%m-%d %H:%M') as origin_utc,
    event_url
from ${earthquakes_in_period}
where magnitude >= 4.5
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
    maxSize=12
    startingZoom=1
    height=460
    title="M4.5+ earthquakes"
    tooltip={[
        {id: 'place', showColumnName: false, valueClass: 'font-semibold'},
        {id: 'magnitude', fmt: '0.0'},
        {id: 'origin_utc', title: 'Origin (UTC)'}
    ]}
/>

```sql regions
select
    region,
    count(*) as earthquakes,
    count(*) filter (where magnitude >= 4.5) as m45_plus,
    max(magnitude) as max_magnitude
from ${earthquakes_in_period}
group by region
order by m45_plus desc, earthquakes desc
```

<DataTable data={regions} search=true rows=15 title="By region">
    <Column id=region />
    <Column id=m45_plus title="M4.5+" />
    <Column id=earthquakes title="All recorded" />
    <Column id=max_magnitude title="Largest" fmt="0.0" />
</DataTable>

Rank regions by the M4.5+ column. The total count measures how dense a region's seismic
network is as much as how active it is: Alaska records thousands of small earthquakes that
would go undetected in most of the world.

## Magnitudes

```sql magnitude_distribution
select
    floor(magnitude * 2) / 2 as magnitude_bin,
    printf('%.1f', floor(magnitude * 2) / 2) as magnitude_from,
    count(*) as earthquakes
from ${earthquakes_in_period}
where magnitude is not null
group by all
order by magnitude_bin
```

<BarChart
    data={magnitude_distribution}
    x=magnitude_from
    y=earthquakes
    sort=false
    yLog=true
    xAxisTitle="Magnitude (bins of 0.5)"
    title="Magnitude distribution (log scale)"
/>

Above about M4.5 the bars fall on a straight line on this log scale: roughly ten times fewer
earthquakes for each unit of magnitude (the Gutenberg-Richter law). Below that, the counts
reflect where small earthquakes can be detected, not how many happen.

```sql largest
select
    strftime(origin_time_utc, '%Y-%m-%d %H:%M') as origin_utc,
    magnitude,
    mag_type,
    place,
    depth_km,
    event_url
from ${earthquakes_in_period}
order by magnitude desc nulls last
limit 10
```

<DataTable data={largest} rows=10 title="Largest earthquakes">
    <Column id=origin_utc title="Origin (UTC)" />
    <Column id=magnitude fmt="0.0" />
    <Column id=mag_type title="Type" />
    <Column id=place />
    <Column id=depth_km title="Depth (km)" fmt="0" />
    <Column id=event_url title="USGS" contentType=link linkLabel="Event page" openInNewTab=true />
</DataTable>

## About the data

- Each earthquake appears once, in its latest version. USGS revises magnitudes, locations and
  status after publishing; the pipeline loads those revisions daily. Deleted events and event
  ids that USGS retired are not counted.
- Magnitudes come from different methods (`mag_type`: ml, mb, mww...). They are comparable in
  broad terms, not to the decimal.
- Source: the [USGS FDSN Event API](https://earthquake.usgs.gov/fdsnws/event/1/). Code and
  design decisions: [github.com/lalobeq/pipeline-usgs](https://github.com/lalobeq/pipeline-usgs).
