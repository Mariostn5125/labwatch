"""Collect, validate and report lab telemetry."""

import argparse
from collections.abc import Sequence
import sys

from labwatch.collectors.base import Clock
from labwatch.config import ConfigError, load_config


def main(argv: Sequence[str] | None = None, *, clock: Clock | None = None) -> int:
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
    args = parser.parse_args(argv)
    if args.command in ("check", "forecast") and args.config is None:
        parser.error(f"{args.command} requires --config")
    if args.config is not None:
        try:
            config = load_config(args.config)
        except ConfigError as error:
            parser.error(str(error))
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
