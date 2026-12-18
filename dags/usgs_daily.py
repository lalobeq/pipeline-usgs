"""Daily USGS earthquake pipeline: extract, check raw freshness, transform.

The DAG only orchestrates. Each task runs one command of the pipeline (the ingest CLI or dbt),
installed in its own virtualenv in the image, and tasks share nothing but files on the data
volume: raw Parquet, the ingestion state and the DuckDB warehouse. Every task is idempotent,
so any of them can be cleared and re-run.

What `extract` does depends on the run:

- Scheduled and manual runs extract incrementally: every event version updated since the
  stored watermark. A missed day needs no catch-up run, because the next run fetches everything
  since the last success; that is why catchup is off.
- Backfill runs (`airflow backfill create`) extract the events whose origin time falls in the
  run's data interval. The USGS API cannot replay past updates, only the current state of
  events by origin time (docs/decisions/0002-incremental-extraction.md).

All tasks share the one-slot pool `usgs_storage`, so two writers never touch the data at the
same time, even when a backfill runs next to a scheduled run.
"""

from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG
from airflow.timetables.interval import CronDataIntervalTimetable

PIPELINE_BIN = "/opt/pipeline/.venv/bin"
DBT_PROJECT_DIR = "/opt/pipeline/dbt"
STORAGE_POOL = "usgs_storage"
# Mirrors ingest.cli.EXIT_NOT_INITIALIZED; the DAG cannot import the pipeline package, which
# lives in a separate virtualenv.
EXIT_NOT_INITIALIZED = 3

# USGS_DATA_DIR is set in docker-compose.yml; dbt reads it too.
EXTRACT_COMMAND = (
    "{% if dag_run.run_type == 'backfill' %}"
    f'{PIPELINE_BIN}/usgs-ingest --data-dir "$USGS_DATA_DIR" backfill'
    " --start {{ data_interval_start.isoformat() }}"
    " --end {{ data_interval_end.isoformat() }}"
    "{% else %}"
    f'{PIPELINE_BIN}/usgs-ingest --data-dir "$USGS_DATA_DIR" incremental'
    "{% endif %}"
)

with DAG(
    dag_id="usgs_daily",
    description="USGS earthquakes: API -> raw Parquet -> dbt on DuckDB",
    # Not schedule="@daily": in Airflow 3 that becomes a CronTriggerTimetable, whose runs have a
    # zero-length data interval (start == end), so a backfill run would have no origin window.
    # CronDataIntervalTimetable gives each run the day [D, D+1), logical date D.
    schedule=CronDataIntervalTimetable("@daily", timezone="UTC"),
    start_date=pendulum.datetime(2026, 9, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=2),
    default_args={
        "pool": STORAGE_POOL,
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(minutes=30),
    },
    tags=["usgs", "earthquakes"],
    doc_md=__doc__,
) as dag:
    extract = BashOperator(
        task_id="extract",
        bash_command=EXTRACT_COMMAND,
        # Network and API failures are transient. The client already retries each request;
        # these retries cover longer outages: 5, then 10, then 20 minutes.
        retries=3,
        retry_exponential_backoff=2.0,
        max_retry_delay=timedelta(minutes=30),
        # usgs-ingest exits 3 when nothing has been ingested yet (a new installation: the
        # scheduled run created on unpause runs before the backfill has loaded anything).
        # Skip instead of failing; raw data without state still exits 1 and fails.
        skip_on_exit_code=EXIT_NOT_INITIALIZED,
        doc_md="Writes new event versions to the raw layer and advances the watermark.",
    )

    check_raw_freshness = BashOperator(
        task_id="check_raw_freshness",
        bash_command=f"{PIPELINE_BIN}/dbt source freshness",
        cwd=DBT_PROJECT_DIR,
        # A stale raw layer is not fixed by retrying: fail and show it.
        retries=0,
        doc_md="Fails if the raw layer got no new data in 50 hours (warns after 26).",
    )

    transform = BashOperator(
        task_id="transform",
        bash_command=f"{PIPELINE_BIN}/dbt build",
        cwd=DBT_PROJECT_DIR,
        doc_md="Builds staging and marts and runs every dbt data and unit test.",
    )

    extract >> check_raw_freshness >> transform
