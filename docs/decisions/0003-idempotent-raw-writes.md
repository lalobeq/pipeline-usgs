# 0003. Idempotent, append-only raw writes keyed by event version

- Status: Accepted
- Date: 2026-12-11

## Context

Running the ingestion twice must not duplicate data, and the raw layer is append-only. Overlap
is expected by design: incremental runs re-read a lookback window, adjacent windows share a
boundary second, and a run that crashes after writing data but before saving state is repeated.

## Decision

- An event **version** is identified by `(id, updated)`. Before writing, the writer reads the
  keys already in the raw layer and skips any version it has seen, including repeats within the
  same run.
- All new versions of a run go into one new file, written to a hidden temporary name
  (`.run_<ts>.parquet.tmp`) and moved into place with `os.replace`, which is atomic. Readers that
  glob `*.parquet` never see a partial file. An existing file is never overwritten.
- State (the watermark) is saved after the data file. If the process dies in between, the next
  run fetches the same versions again and deduplication drops them.

In short: at-least-once delivery plus an idempotent sink gives effectively-once results.

## Alternatives considered

- **Deterministic file name per extraction window, overwritten on re-run.** Breaks the
  append-only rule and loses intermediate versions if the event changed between runs.
- **No deduplication in raw, only in staging.** Simpler ingestion, but every re-run would add
  duplicate rows and the raw layer would grow with noise.
- **Write state and data in one transaction (for example, both in DuckDB).** Stronger, but
  couples the raw layer to a database. Ordering the writes and making them idempotent gives the
  same guarantee with plain files.

## Consequences

- Reading existing keys scans two columns of every raw file. At ~130,000 versions per year this
  takes milliseconds; at a much larger scale a separate key index or a manifest would be needed.
- A run that finds no new versions writes no file.
- Concurrent runs could both miss each other's keys; runs must be serialized (see ADR 0002).
