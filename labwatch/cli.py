"""Collect, validate and report lab telemetry."""

import argparse
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
import sys

from labwatch.collectors.base import Clock, FixedClock, HTTPTransport
from labwatch.config import ConfigError, load_config


def main(
    argv: Sequence[str] | None = None, *, clock: Clock | None = None, http: HTTPTransport | None = None,
) -> int:
    """Run the selected command."""
    parser = argparse.ArgumentParser(prog="labwatch", description=__doc__)
    parser.add_argument("--config", help="Path to external TOML configuration")
    subparsers = parser.add_subparsers(dest="command", required=True)
    for command, description in (
        ("collect", "Collect telemetry"),
        ("check", "Check data quality"),
        ("forecast", "Forecast storage exhaustion"),
        ("alert", "Evaluate and send grouped alerts"),
        ("report", "Write a weekly Markdown summary"),
    ):
        subparser = subparsers.add_parser(command, help=description)
        subparser.add_argument(
            "--config", default=argparse.SUPPRESS,
            help="Path to external TOML configuration",
        )
        if command == "report":
            subparser.add_argument("--output", type=Path, help="Write Markdown to this path instead of stdout")
    args = parser.parse_args(argv)
    if args.command in ("check", "forecast", "alert", "report") and args.config is None:
        parser.error(f"{args.command} requires --config")
    if args.config is not None:
        try:
            config = load_config(args.config)
        except ConfigError as error:
            parser.error(str(error))
        if args.command == "report":
            import duckdb

            from labwatch.report import run
            from labwatch.store import DataDirectoryLockedError

            try:
                report_clock = clock if clock is not None else FixedClock(datetime.now(UTC))
                markdown = run(config, clock=report_clock, output=args.output)
                if args.output is None:
                    print(markdown, end="")
            except DataDirectoryLockedError as error:
                print(f"labwatch: {error}", file=sys.stderr)
                return 1
            except (duckdb.Error, OSError, ValueError, KeyError, TypeError, OverflowError):
                print("labwatch: could not write weekly report", file=sys.stderr)
                return 1
            return 0
        if args.command == "alert":
            import duckdb

            from labwatch.notify import run
            from labwatch.store import DataDirectoryLockedError

            try:
                delivery = run(config, clock=clock, http=http)
            except ConfigError as error:
                parser.error(str(error))
            except DataDirectoryLockedError as error:
                print(f"labwatch: {error}", file=sys.stderr)
                return 1
            except (duckdb.Error, OSError, ValueError, KeyError, TypeError, OverflowError):
                print("labwatch: could not evaluate or deliver alerts", file=sys.stderr)
                return 1
            print(f"Alerts: {delivery.sent} sent, {delivery.suppressed} suppressed, {len(delivery.failures)} failed")
            for failure in delivery.failures:
                print(f"labwatch: delivery {failure.delivery_id} failed ({failure.code})", file=sys.stderr)
            return int(bool(delivery.failures))
        if args.command == "forecast":
            import duckdb

            from labwatch.forecast import format_summary, run
            from labwatch.store import DataDirectoryLockedError

            try:
                summaries = run(config, clock=clock)
            except DataDirectoryLockedError as error:
                print(f"labwatch: {error}", file=sys.stderr)
                return 1
            except (duckdb.Error, OSError, ValueError, KeyError, TypeError):
                print("labwatch: could not forecast storage", file=sys.stderr)
                return 1
            print(format_summary(summaries))
            return 0
        if args.command == "check":
            import duckdb

            from labwatch.quality import load
            from labwatch.store import DataDirectoryLockedError

            try:
                _, failures = load(config, clock=clock)
            except DataDirectoryLockedError as error:
                print(f"labwatch: {error}", file=sys.stderr)
                return 1
            except (duckdb.Error, OSError):
                print("labwatch: could not load telemetry", file=sys.stderr)
                return 1
            print(f"Quality check: {len(failures)} failure(s)")
            for item in failures:
                print(f"{item.entity_id}\t{item.rule}\t{item.severity}\t{item.observed_at.isoformat()}\t"
                      f"{item.run_id or '-'}\t{item.detail}")
            return int(bool(failures))
    parser.exit(2, f"labwatch: {args.command} is not implemented yet\n")
