"""Build the raw-layer sample that CI runs `dbt build` on.

Takes every version of a few hundred events from a real raw layer, chosen so the sample
contains each case the models handle: revised events, deletions, association stubs, ids that
USGS retired in favor of another, Mexico versus New Mexico, events above sea level and
non-earthquake events. The rest is a deterministic pseudo-random draw.

    uv run python tests/fixtures/make_raw_sample.py data tests/fixtures/data

Rows are copied unchanged, with the raw schema, one file per ingestion_date partition.
"""

from __future__ import annotations

import argparse
import shutil
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from ingest.pipeline import RAW_SUBDIR
from ingest.raw_writer import RAW_SCHEMA

# How many events of each kind to take. md5(id) orders them, so the draw is repeatable.
SELECTION_SQL = """
with latest as (
    select * from raw
    qualify row_number() over (partition by id order by updated desc, ingested_at desc) = 1
),
listed as (
    -- Ids that a newer live event lists in its `ids` field: retired ids and stubs.
    select distinct trim(listed_id) as listed_id, l.id as listing_id
    from latest l, unnest(string_split(l.ids, ',')) as t(listed_id)
    where l.status in ('automatic', 'reviewed') and trim(listed_id) not in ('', l.id)
),
superseded as (
    select o.id as old_id, s.listing_id as new_id
    from latest o
    join listed s on s.listed_id = o.id
    join latest n on n.id = s.listing_id and n.updated > o.updated
    where o.status in ('automatic', 'reviewed')
),
picks as (
    (select id from latest where id in (select id from raw group by id having count(*) > 1)
        order by md5(id) limit 60)
    union all (select id from latest where status = 'deleted' order by md5(id) limit 15)
    union all (select id from latest where status is null order by md5(id) limit 6)
    union all (select listing_id from listed
        where listed_id in (select id from latest where status is null)
        order by md5(listed_id) limit 6)
    union all (select old_id from (select * from superseded order by md5(old_id) limit 8))
    union all (select new_id from (select * from superseded order by md5(old_id) limit 8))
    union all (select id from latest where place like '%, Mexico' order by md5(id) limit 15)
    union all (select id from latest where place like '%, MX' order by md5(id) limit 5)
    union all (select id from latest where place like '%New Mexico' order by md5(id) limit 5)
    union all (select id from latest where place like '%Georgia' order by md5(id) limit 4)
    union all (select id from latest where depth < 0 order by md5(id) limit 5)
    union all (select id from latest where type <> 'earthquake' order by md5(id) limit 10)
    union all (select id from latest order by md5(id) limit 150)
)
select distinct id from picks
"""


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("source_data_dir", type=Path, help="data dir with a full raw layer")
    parser.add_argument("target_data_dir", type=Path, help="data dir to write the sample to")
    args = parser.parse_args()

    source = args.source_data_dir / RAW_SUBDIR
    target = args.target_data_dir / RAW_SUBDIR

    con = duckdb.connect()
    con.read_parquet(str(source / "*" / "*.parquet"), hive_partitioning=True).create_view("raw")
    ids = pa.array([row[0] for row in con.sql(SELECTION_SQL).fetchall()], pa.string())

    if target.exists():
        shutil.rmtree(target)
    rows = 0
    for partition in sorted(source.glob("ingestion_date=*")):
        files = sorted(partition.glob("*.parquet"))
        table = pa.concat_tables(pq.read_table(f, schema=RAW_SCHEMA) for f in files)
        sample = table.filter(pc.is_in(table["id"], value_set=ids))
        if sample.num_rows:
            (target / partition.name).mkdir(parents=True)
            pq.write_table(sample, target / partition.name / "sample.parquet", compression="zstd")
            rows += sample.num_rows
    print(f"{len(ids)} events, {rows} versions written to {target}")


if __name__ == "__main__":
    main()
