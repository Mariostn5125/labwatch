"""Command-line entry point; pipeline commands are reserved for later milestones."""

import argparse
from collections.abc import Sequence


def main(argv: Sequence[str] | None = None) -> int:
    """Parse a command and report its unimplemented status explicitly."""
    parser = argparse.ArgumentParser(prog="labwatch", description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)
    for command, description in (
        ("collect", "Collect telemetry"),
        ("check", "Check data quality"),
        ("forecast", "Forecast storage exhaustion"),
        ("alert", "Evaluate and send grouped alerts"),
        ("report", "Write a weekly Markdown summary"),
    ):
        subparsers.add_parser(command, help=description)
    args = parser.parse_args(argv)
    parser.exit(2, f"labwatch: {args.command} is not implemented yet\n")
