"""Command-line entry point: `usgs-ingest backfill` and `usgs-ingest incremental`."""

from __future__ import annotations

import argparse
import logging
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx

from ingest.client import UsgsApiError, UsgsClient
from ingest.pipeline import (
    DEFAULT_LOOKBACK,
    MissingStateError,
    NotInitializedError,
    ScopeGapError,
    run_backfill,
    run_incremental,
)
from ingest.raw_writer import SchemaError

log = logging.getLogger("ingest")

# Exit codes are the contract with whatever runs the CLI (Airflow skips on EXIT_NOT_INITIALIZED).
# argparse uses 2 for invalid arguments.
EXIT_OK = 0
EXIT_FAILED = 1
EXIT_NOT_INITIALIZED = 3


def parse_utc(value: str) -> datetime:
    """Parse an ISO-8601 date or datetime; values without an offset are taken as UTC."""
    try:
        moment = datetime.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"not an ISO-8601 date or datetime: {value!r}") from exc
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=UTC)
    return moment.astimezone(UTC)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="usgs-ingest",
        description="Ingest USGS earthquake events into the append-only Parquet raw layer.",
    )
    parser.add_argument(
        "--data-dir", type=Path, default=Path("data"), help="root data directory (default: data)"
    )
    commands = parser.add_subparsers(dest="command", required=True)

    backfill = commands.add_parser(
        "backfill", help="load events by origin time; creates the watermark on first use"
    )
    backfill.add_argument("--start", type=parse_utc, required=True, help="origin time from (UTC)")
    backfill.add_argument("--end", type=parse_utc, required=True, help="origin time to (UTC)")

    incremental = commands.add_parser(
        "incremental", help="load new events and revisions since the watermark"
    )
    incremental.add_argument(
        "--lookback-minutes",
        type=int,
        default=int(DEFAULT_LOOKBACK.total_seconds() // 60),
        help="overlap subtracted from the watermark (default: %(default)s)",
    )
    incremental.add_argument(
        "--updated-after",
        type=parse_utc,
        help="use this instead of the stored watermark (no lookback applied)",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.command == "backfill" and args.start >= args.end:
        parser.error("--start must be before --end")

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    try:
        with UsgsClient() as client:
            if args.command == "backfill":
                summary = run_backfill(client, args.data_dir, start=args.start, end=args.end)
            else:
                summary = run_incremental(
                    client,
                    args.data_dir,
                    lookback=timedelta(minutes=args.lookback_minutes),
                    updated_after=args.updated_after,
                )
    except (
        MissingStateError,
        ScopeGapError,
        UsgsApiError,
        SchemaError,
        httpx.TransportError,
    ) as exc:
        log.error("%s failed: %s", args.command, exc)
        return EXIT_FAILED
    except NotInitializedError as exc:
        log.warning("%s skipped: %s", args.command, exc)
        return EXIT_NOT_INITIALIZED

    log.info(
        "%s done: received=%d written=%d file=%s watermark=%s origin_start=%s",
        args.command,
        summary.write.received,
        summary.write.written,
        summary.write.path,
        summary.state.watermark.isoformat(),
        summary.state.origin_start.isoformat(),
    )
    return EXIT_OK
