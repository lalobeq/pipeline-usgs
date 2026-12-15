# 0008. Regions from the place text; Mexico by normalized label

- Status: Accepted
- Date: 2026-12-14

## Context

USGS gives each event a free-text `place` such as `7 km NW of The Geysers, CA`. In three months of
live data:

- 97% follow "distance direction of town, region"; the rest are oceanic names without a comma
  (`Mid-Indian Ridge`).
- US states appear abbreviated (`CA`, `NV`) or in full (`Texas`, `Alaska`).
- Mexico appears as `MX` (ci network, Baja California) and `Mexico` (us network).
- `New Mexico` contains `Mexico`: a text filter would add 894 events to the 215 in Mexico.
- `Georgia` is both a US state and a country; one event near Bak'uriani (longitude 43.6) shares
  the label with five in the state.
- Catalog completeness depends on network density: in three months Alaska has 13,208 earthquakes
  but 86 of M4.5+, while Vanuatu has 392 and 266.

## Decision

- `region_raw` = text after the last comma of `place`, or the whole text.
- A seed, `region_aliases.csv`, maps aliases to a region and country: the 50 state abbreviations and
  names, US territories, `MX` and `Mexico`. Unmapped labels keep their text and have no country.
- `Georgia` with positive longitude becomes `Georgia (country)`.
- `dim_region` uses the region name as a natural key.
- `mx_earthquakes` keeps `region = 'Mexico'`.
- `mart_daily_activity` adds `event_count_m45_plus` for comparing regions.

## Alternatives considered

- **Mexico by coordinates** (point in a Mexico polygon with DuckDB's `spatial` extension). More
  exact for offshore events labeled with a neighboring country, but adds an extension and a
  boundary file to the repository. Revisit if the dashboard needs it.
- **A surrogate key for regions.** A region has no identity other than its name.
- **A full country list in the seed.** More complete `country`, more data to maintain, and no
  current consumer needs it.

## Consequences

- Offshore events near Mexico labeled with another country are not in the Mexico view.
- Raw counts per region measure network density as much as seismicity; the dashboard must compare
  regions with the M4.5+ count.
- A new ambiguous label would need another rule; the seed and the Georgia rule are the places to
  look.
