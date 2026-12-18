# Airflow image with the pipeline installed in its own virtualenv.
#
# The pipeline (ingest package + dbt) is installed from uv.lock into /opt/pipeline/.venv, so it
# runs with exactly the versions the test suite ran with and never touches Airflow's own
# environment, which is pinned by Airflow's constraints file. Tasks call its executables:
# /opt/pipeline/.venv/bin/usgs-ingest and /opt/pipeline/.venv/bin/dbt.
FROM apache/airflow:3.4.1-python3.12

COPY --from=ghcr.io/astral-sh/uv:0.11.16 /uv /usr/local/bin/uv

ENV UV_PROJECT_ENVIRONMENT=/opt/pipeline/.venv \
    UV_PYTHON_DOWNLOADS=never \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy

USER root
RUN mkdir -p /opt/pipeline/data && chown -R airflow:0 /opt/pipeline
USER airflow
WORKDIR /opt/pipeline

# The image's VIRTUAL_ENV points at Airflow's own environment (/home/airflow/.local); unset it
# and build from the base interpreter so the two environments share nothing.
# Dependencies first, so editing code does not reinstall them.
COPY --chown=airflow:0 pyproject.toml uv.lock README.md ./
RUN env -u VIRTUAL_ENV uv sync --frozen --no-default-groups --group dbt --no-install-project \
        --python /usr/python/bin/python3

COPY --chown=airflow:0 src ./src
COPY --chown=airflow:0 dbt ./dbt
RUN env -u VIRTUAL_ENV uv sync --frozen --no-default-groups --group dbt --no-editable \
        --python /usr/python/bin/python3

WORKDIR /opt/airflow
