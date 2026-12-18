"""Integrity tests for the usgs_daily DAG.

They import Airflow, so they run inside the Airflow image:

    docker compose run --rm airflow-cli bash -c \
        "pip install -q pytest && python -m pytest -q /opt/airflow/tests"

On the host, where Airflow is not installed, they are skipped.
"""

from __future__ import annotations

import importlib.util
from datetime import timedelta
from pathlib import Path
from types import ModuleType, SimpleNamespace

import pytest

pytest.importorskip("airflow")

import pendulum  # noqa: E402  (only importable where Airflow is installed)
from jinja2 import Template  # noqa: E402


def load_dag_module() -> ModuleType:
    here = Path(__file__).resolve()
    dag_file = next(
        parent / "dags" / "usgs_daily.py"
        for parent in here.parents
        if (parent / "dags" / "usgs_daily.py").exists()
    )
    spec = importlib.util.spec_from_file_location("usgs_daily", dag_file)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def module() -> ModuleType:
    return load_dag_module()


@pytest.fixture(scope="module")
def dag(module):
    return module.dag


def render_extract(module: ModuleType, run_type: str) -> str:
    return Template(module.EXTRACT_COMMAND).render(
        dag_run=SimpleNamespace(run_type=run_type),
        data_interval_start=pendulum.datetime(2026, 9, 1, tz="UTC"),
        data_interval_end=pendulum.datetime(2026, 9, 2, tz="UTC"),
    )


def test_tasks_run_in_order(dag):
    assert [task.task_id for task in dag.topological_sort()] == [
        "extract",
        "check_raw_freshness",
        "transform",
    ]
    assert dag.get_task("check_raw_freshness").upstream_task_ids == {"extract"}
    assert dag.get_task("transform").upstream_task_ids == {"check_raw_freshness"}


def test_runs_daily_one_at_a_time_without_catchup(dag):
    assert dag.catchup is False
    assert dag.max_active_runs == 1
    assert dag.dagrun_timeout == timedelta(hours=2)


def test_runs_cover_a_whole_day_of_data(dag):
    # "@daily" alone would be a CronTriggerTimetable in Airflow 3: zero-length data intervals,
    # which would give backfill runs an empty origin window.
    from airflow.timetables.interval import CronDataIntervalTimetable

    assert isinstance(dag.timetable, CronDataIntervalTimetable)


def test_every_task_uses_the_one_slot_storage_pool(dag):
    assert {task.pool for task in dag.tasks} == {"usgs_storage"}


def test_retries_match_what_each_failure_needs(dag):
    extract = dag.get_task("extract")
    assert extract.retries == 3
    assert extract.retry_exponential_backoff == 2.0
    assert dag.get_task("check_raw_freshness").retries == 0
    assert dag.get_task("transform").retries == 1
    assert all(task.execution_timeout == timedelta(minutes=30) for task in dag.tasks)


def test_extract_is_skipped_when_nothing_has_been_ingested_yet(dag):
    skip_codes = dag.get_task("extract").skip_on_exit_code
    assert 3 in (skip_codes if isinstance(skip_codes, list | tuple | set) else [skip_codes])


def test_backfill_runs_extract_their_origin_window(module):
    command = render_extract(module, "backfill")

    assert "usgs-ingest" in command
    assert "backfill --start 2026-09-01T00:00:00+00:00 --end 2026-09-02T00:00:00+00:00" in command
    assert "incremental" not in command


@pytest.mark.parametrize("run_type", ["scheduled", "manual"])
def test_other_runs_extract_incrementally(module, run_type):
    command = render_extract(module, run_type)

    assert command.endswith("incremental")
    assert "backfill" not in command
