"""Smoke coverage for the public command-line interface."""

from contextlib import redirect_stderr, redirect_stdout
from datetime import UTC, datetime
from io import StringIO
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

from labwatch.cli import main
from labwatch.collectors.base import FixedClock, FixtureTransport
from labwatch.store import RawStore


ROOT = Path(__file__).resolve().parents[1]


class CLISmokeTest(unittest.TestCase):
    def test_cli_entry_point(self) -> None:
        commands = ("collect", "check", "forecast", "alert", "report")
        help_result = subprocess.run(
            [sys.executable, "-m", "labwatch", "--help"],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(help_result.returncode, 0, help_result.stderr)
        self.assertIn("usage: labwatch", help_result.stdout)
        for command in commands:
            with self.subTest(command=command):
                self.assertIn(command, help_result.stdout)
                result = subprocess.run(
                    [sys.executable, "-m", "labwatch", command],
                    capture_output=True,
                    text=True,
                    check=False,
                )
                self.assertEqual(result.returncode, 2)
                if command in ("check", "forecast", "alert", "report"):
                    message = f"{command} requires --config"
                else:
                    message = f"{command} is not implemented yet"
                self.assertIn(message, result.stderr)


class AlertCLITest(unittest.TestCase):
    def setUp(self) -> None:
        self.directory = Path(self.enterContext(TemporaryDirectory(dir=ROOT)))
        self.config_path = self.directory / "config.toml"
        fixture = ROOT / "tests/fixtures/config.toml"
        self.config_path.write_text(fixture.read_text(encoding="utf-8"), encoding="utf-8")
        self.option = ["--config", str(self.config_path)]
        self.clock = FixedClock(datetime(2030, 2, 1, tzinfo=UTC))
        self.http = FixtureTransport(())

    def test_alert_accepts_config_in_both_positions_and_refreshes(self) -> None:
        for args in (["alert", *self.option], [*self.option, "alert"]):
            with self.subTest(args=args):
                output, errors = StringIO(), StringIO()
                with redirect_stdout(output), redirect_stderr(errors):
                    self.assertEqual(main(args, clock=self.clock, http=self.http), 0)
                self.assertIn("0 sent, 0 suppressed, 0 failed", output.getvalue())
                self.assertEqual(errors.getvalue(), "")
        self.assertTrue((self.directory / "sample-data/analytics.duckdb").exists())
        self.assertTrue((self.directory / "sample-data/state.duckdb").exists())

    def test_alert_returns_one_on_lock_contention(self) -> None:
        errors = StringIO()
        with RawStore(self.directory / "sample-data").write_lock(), redirect_stderr(errors):
            self.assertEqual(main(["alert", *self.option], clock=self.clock, http=self.http), 1)
        self.assertIn("data directory is locked", errors.getvalue())

    def test_alert_exits_two_on_invalid_configuration(self) -> None:
        self.config_path.write_text("[runtime]\n", encoding="utf-8")
        errors = StringIO()
        with redirect_stderr(errors), self.assertRaises(SystemExit) as caught:
            main(["alert", *self.option], clock=self.clock, http=self.http)
        self.assertEqual(caught.exception.code, 2)
        self.assertIn("missing required fields", errors.getvalue())
        self.assertFalse((self.directory / "sample-data").exists())
