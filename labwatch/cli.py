"""Command-line entry point; pipeline commands are reserved for later milestones."""

import argparse
from collections.abc import Sequence

from labwatch.config import ConfigError, load_config


def main(argv: Sequence[str] | None = None) -> int:
    """Parse a command and report its unimplemented status explicitly."""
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
    if args.config is not None:
        try:
            load_config(args.config)
        except ConfigError as error:
            parser.error(str(error))
    parser.exit(2, f"labwatch: {args.command} is not implemented yet\n")
