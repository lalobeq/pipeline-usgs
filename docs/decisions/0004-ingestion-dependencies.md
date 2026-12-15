# 0004. Minimal dependencies for ingestion

- Status: Accepted
- Date: 2026-12-11

## Context

The ingestion package needs an HTTP client with retries, a Parquet writer, a CLI and test
doubles for the API. Every dependency is something to install in the Airflow image, keep
updated and explain.

## Decision

Runtime dependencies are `httpx` and `pyarrow` only.

| Need | Choice | Why |
| --- | --- | --- |
| Python | 3.12 | Supported by dbt and the Airflow images; to be confirmed in phases 2 and 3. |
| HTTP | `httpx` | Fine-grained timeouts and a built-in `MockTransport` for tests. |
| Retries | Own loop (~30 lines) | Retries network errors, 429 and 5xx with exponential backoff and full jitter, honours `Retry-After`, and fails fast on other 4xx. |
| Parquet | `pyarrow` | Explicit schema as the raw contract; the reference Parquet implementation. |
| CLI | `argparse` | Standard library; two subcommands do not justify a framework. |
| API test doubles | `httpx.MockTransport` + an in-memory fake | No extra dependency; the fake reproduces the measured API behaviour. |

## Alternatives considered

- **`requests`**: mature, but needs a third-party library to mock and has coarser timeouts.
- **`tenacity`** for retries: expressive, but one more dependency for a policy that fits in a
  short, testable function.
- **httpx transport retries**: only retry connection failures, not 5xx or 429.
- **pandas** for Parquet: heavy, and integer columns with nulls become floats unless nullable
  dtypes are managed carefully.
- **polars or duckdb** for Parquet: both capable; pyarrow gives the most explicit schema control
  with the smallest surface.
- **typer or click**: nicer help output, not needed yet.

## Consequences

- The retry policy is our code to maintain and is covered by unit tests.
- `pyarrow` validation gaps (silent float-to-int truncation) are handled explicitly in the
  writer.
