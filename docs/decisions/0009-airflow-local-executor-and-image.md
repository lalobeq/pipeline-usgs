# 0009. Airflow 3.4 with LocalExecutor; pipeline in its own virtualenv in the image

- Status: Accepted
- Date: 2026-12-17

## Context

The pipeline runs daily on Apache Airflow in Docker Compose, on one machine. In December 2026:

- The stable release is Airflow 3.4.1, with the official image `apache/airflow:3.4.1-python3.12`
  (the project uses Python 3.12).
- The official `docker-compose.yaml` uses the CeleryExecutor: Postgres, Redis, API server,
  scheduler, DAG processor, Celery worker, triggerer, and optional Flower. It asks for at least
  4 GB of memory for Docker (8 GB ideally).
- The docs recommend extending the image with a Dockerfile; `_PIP_ADDITIONAL_REQUIREMENTS` is
  for quick checks only.
- Airflow 3.4.1 and dbt-core 1.11 resolve together in one environment (156 packages), so a shared
  environment would work today.

## Decision

- **LocalExecutor.** The compose file keeps Postgres, `airflow-init`, the API server (UI on
  :8080), the scheduler and the DAG processor. The scheduler runs tasks as subprocesses.
- **The pipeline lives in `/opt/pipeline/.venv`**, built with `uv sync --frozen` from `uv.lock`
  (dbt group only, no dev tools). Tasks call `/opt/pipeline/.venv/bin/usgs-ingest` and
  `/opt/pipeline/.venv/bin/dbt`.
- `./data` is mounted at `/opt/pipeline/data` and shared with the host CLI; `./dags` is mounted
  so DAG edits need no rebuild. Code in `src/` and `dbt/` is baked into the image.
- Example DAGs are off and new DAGs start paused.

## Alternatives considered

- **CeleryExecutor (the official default).** Distributes tasks across machines. With one daily
  DAG of three tasks on a laptop it only adds Redis, a worker and Flower to run and to fit in
  memory.
- **Install the pipeline into Airflow's environment.** Possible, since the packages resolve, but
  the image pins Airflow's dependencies with a constraints file. Our exact versions would then
  depend on Airflow's pins, not on `uv.lock`, so production would not run the versions the tests
  ran with, and every Airflow or dbt upgrade would have to negotiate with the other.
- **`DockerOperator` with a separate pipeline image.** The strongest isolation, but Airflow would
  need the Docker socket mounted, which gives its containers control of the host's Docker.
- **Astronomer Cosmos** (one Airflow task per dbt model). Finer retries and lineage in the UI,
  one more dependency; `dbt build` already orders models and stops downstream of failures.

## Consequences

- Changes in `src/` or `dbt/` need `docker compose build`; DAG changes do not.
- The DAG integrity tests import Airflow, so they run inside the image, not in the host
  environment (installing Airflow on the host only for them would add ~150 packages).
- Moving to a cluster later means switching the executor; the DAG does not change.
