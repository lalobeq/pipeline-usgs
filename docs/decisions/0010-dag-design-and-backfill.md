# 0010. A thin daily DAG; backfill runs extract their origin window

- Status: Accepted
- Date: 2026-12-17

## Context

The pipeline needs a daily schedule, a backfill of at least three months, retries and clear task
boundaries. Two properties of the extraction (ADR 0002) shape the DAG:

- Daily extraction is stateful: it fetches everything updated since the stored watermark, not
  "the updates of day D". The API has no `updatedbefore` and no past versions, so a past day can
  only be reloaded as a snapshot of the events whose *origin time* falls in it.
- Everything is written to shared files (raw Parquet, state JSON, DuckDB warehouse) that must
  not have two writers at once.

Airflow 3 facts that matter here, from the docs:

- `catchup` defaults to `False` and `schedule` to `None`.
- `next_ds`, `prev_ds` and `execution_date` are gone from the task context.
- Backfills are created with `airflow backfill create`, and their `max_active_runs` is independent
  of the DAG's.
- `retry_exponential_backoff` is now a multiplier (`2.0` doubles the delay), not a boolean.

Two more were found while building it:

- **`schedule="@daily"` gives runs no data interval.** `[scheduler] create_cron_data_intervals`
  defaults to `False`, so a cron schedule becomes a `CronTriggerTimetable`, whose runs have
  `data_interval_start == data_interval_end`. A backfill run would get an empty origin window.
- **Queued runs, backfill runs included, only start when the DAG is unpaused.** This comes from the
  scheduler's query (`DagModel.is_paused == false()` in `airflow/models/dagrun.py`); the backfill
  docs do not say it. Unpausing also creates the latest scheduled run, which on a new installation
  can run before the backfill has loaded anything.

## Decision

One DAG, `usgs_daily`, scheduled with `CronDataIntervalTimetable("@daily", timezone="UTC")`
(each run covers the day [D, D+1)), starting 2026-09-01, three tasks:

```text
extract  >>  check_raw_freshness  >>  transform
```

- `extract` runs `usgs-ingest incremental`, except in backfill runs
  (`dag_run.run_type == 'backfill'`), where it runs
  `usgs-ingest backfill --start {{ data_interval_start }} --end {{ data_interval_end }}`.
- `check_raw_freshness` runs `dbt source freshness`; `transform` runs `dbt build`.
- Each task is one command and the tasks share only files, never XCom. Business logic stays in the
  package and in dbt, where it is tested.
- `catchup=False`, `max_active_runs=1`, `dagrun_timeout=2h`, `execution_timeout=30min` per task.
- Retries by failure type: `extract` 3 (5, 10, 20 minutes; the API client also retries each
  request), `transform` 1, `check_raw_freshness` 0.
- Every task uses the pool `usgs_storage` with one slot, created by `airflow-init`.
- The CLI's exit codes are the contract with Airflow: 0 ok, 1 failed, 3 not initialized (an
  incremental run with no state and an empty raw layer). `extract` skips on 3
  (`skip_on_exit_code`). Raw data without state still exits 1, so a lost state file fails loudly.
- Failures are visible in the Airflow UI; no email or chat alerts yet.

## Alternatives considered

- **Catchup instead of the watermark.** A week offline would create seven runs that each fetch the
  same updates. The watermark already recovers everything since the last success in one run.
- **A separate, manually triggered backfill DAG with start/end parameters.** Faster (one call
  covers months), but gives up Airflow's backfill: per-day runs, per-day retries, the
  `--reprocess-behavior failed` option and visibility in the UI.
- **Branching on the run type** (`@task.branch` with two extract tasks). More visible in the
  graph, but needs trigger rules on the downstream task for a choice one template expresses.
- **Relying on `max_active_runs` for exclusion.** It does not cover a backfill running next to a
  scheduled run; the pool does.
- **`create_cron_data_intervals = True` in the Airflow configuration.** Restores data intervals for
  every cron schedule, but hides a behavior this DAG depends on in global configuration; the
  explicit timetable is visible in the DAG and covered by a test.
- **Failing (and retrying) the scheduled run until the backfill creates the state.** Works
  through retry timing, which is an implicit ordering; the exit code makes the case explicit.

## Consequences

- **Bootstrap:** unpause the DAG and create the backfill, in either order. A scheduled run that
  starts before anything is loaded skips its tasks. The first time, the backfill's first day ran
  first and created the state.
- **The first incremental run after the first backfilled day** fetches everything updated since
  the end of that day, which in practice is the whole range. In the first live run the first
  backfilled day wrote 394 event versions and the incremental run after it wrote 40,546. Of the
  remaining 106 backfill days, 99 wrote nothing and 7 wrote 1 to 4 versions each, because the raw
  deduplication had already seen almost all of their versions.
- Deterministic failures (a schema violation) spend their retries before failing. That costs
  minutes and loses no data, because the watermark only advances after a successful write.
- The pool serializes only Airflow tasks: running the host CLI while Airflow runs is not
  protected.
